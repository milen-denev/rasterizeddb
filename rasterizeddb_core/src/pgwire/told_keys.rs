//! What an integrity error tells of the values it is about, to a role that is
//! no superuser. PostgreSQL gives a key (`Key (a)=(1) already exists.`) where
//! the role may read every column of it and no row security holds it to some
//! of the table's rows; of a row that breaks a check (`Failing row contains
//! (1, x).`) the columns it may read and those the statement itself wrote
//! (`ExecBuildSlotValueDescription`), and nothing under row security.
//!
//! The engine's message names a key's constraint and not its table
//! (`rql::failing_row` keeps that beside it). Where it is not kept, a name
//! that several tables have for a constraint is taken for all of them.

use super::*;
use crate::core::rql::failing_row::FailingRow;
use crate::core::rql::{collation, declared_partitions, expression_key, lock_set, policies, privileges, unique_key, view_marks::Who};

/// Where the engine's words for a duplicate begin to say what repeats
/// (`Table::duplicate_key`): after the constraint's name.
const HOLDS: &str = "\": key (";

/// Who is told.
pub(super) struct Reader<'a> {
    role: &'a str,
    /// Tables of its own besides those the catalogue says are: a session's
    /// temporary ones.
    own: Vec<&'a str>,
    tx: Option<TxId>,
}

impl<'a> Reader<'a> {
    fn of(state: &'a SessionState) -> Reader<'a> {
        Reader {
            role: &state.principal.name,
            own: state.temp_tables.iter().map(|t| t.real.as_str()).collect(),
            tx: state.current_tx(),
        }
    }

    pub(super) fn role(role: &'a str) -> Reader<'a> {
        Reader { role, own: Vec::new(), tx: None }
    }
}

/// `message`, a duplicate's or a foreign key's, without the values of its
/// key, where the session's role is not told them. `None` leaves it as it is.
pub(super) async fn shortened(database: &Arc<Database>, state: &SessionState, message: &str) -> Option<String> {
    shortened_in(database, state, message, state.current_tx()).await
}

/// [`shortened`] by the rights and the tables that `tx` sees: a block's own,
/// where its session has let go of it to commit it.
pub(super) async fn shortened_in(database: &Arc<Database>, state: &SessionState, message: &str, tx: Option<TxId>) -> Option<String> {
    if !policy_paths::held_role(state) {
        return None;
    }
    let about = state.failing_row.as_deref().filter(|row| head(&row.message) == head(message));
    shortened_for(database, &Reader { tx, ..Reader::of(state) }, about, message).await
}

/// Before `sql` is run for another statement: what stood before, for
/// [`body_ends`]. A client's text (`client_text`) that writes, and that a
/// role runs which may read some columns only, is kept: what it writes is
/// the role's to be told ([`with_its_row`]).
pub(super) fn body_begins(state: &mut SessionState, sql: &str, client_text: bool) -> Option<Option<String>> {
    state.key_settled = None;
    if !client_text {
        return None;
    }
    let writes = || {
        let sql = crate::core::sql_scan::after_leading_comments(sql);
        ["INSERT", "UPDATE", "WITH"].iter().any(|word| crate::core::sql_scan::starts_with_keyword(sql, word))
    };
    let text = (!state.principal.may_administer() && writes()).then(|| sql.to_string());
    Some(std::mem::replace(&mut state.body_text, text))
}

pub(super) fn body_ends(state: &mut SessionState, before: Option<Option<String>>) {
    if let Some(before) = before {
        state.body_text = before;
    }
}

/// `message` up to the key it names.
fn head(message: &str) -> &str {
    message.find(HOLDS).map_or(message, |at| &message[..=at])
}

/// [`shortened`], for `reader`. `about` is what the engine kept of the error.
pub(super) async fn shortened_for(database: &Arc<Database>, reader: &Reader<'_>, about: Option<&FailingRow>, message: &str) -> Option<String> {
    if let Some(short) = foreign_key_shortened(database, reader, message).await {
        return short;
    }
    const SAID: [&str; 4] = [
        "violates unique constraint \"",
        "could not create unique index \"",
        "violates exclusion constraint \"",
        "could not create exclusion constraint \"",
    ];
    let said = SAID
        .iter()
        .find_map(|words| message.find(words))
        .filter(|at| message[*at..].contains(HOLDS))?;
    let name = quoted_constraint(&message[said..])?;
    let mut keys = Vec::new();
    database.each_schema(|table, schema| {
        if about.is_none_or(|row| row.table.eq_ignore_ascii_case(table)) {
            keys.extend(columns_of(schema, name).into_iter().map(|columns| (table.to_string(), columns)));
        }
    });
    // An index that is to be is in no schema yet: its owner makes it, who
    // may read the whole table.
    if let Some(row) = about.filter(|_| keys.is_empty()) {
        keys.push((row.table.clone(), vec![String::new()]));
    }
    if told(database, reader, keys).await {
        return None;
    }
    let end = said + message[said..].find(HOLDS)? + 1;
    Some(message[..end].to_string())
}

/// `None` when `message` is no foreign key's with a key in it, else what
/// [`shortened_for`] answers: `Key is not present in table "p".` instead of
/// `Key (a)=(1) is not present in table "p".`, as PostgreSQL does.
async fn foreign_key_shortened(database: &Arc<Database>, reader: &Reader<'_>, message: &str) -> Option<Option<String>> {
    let quoted = |text: &str| text.split_once('"').map(|(name, _)| name.to_string());
    let at = message.find(": key (")?;
    let before = &message[..at];
    let (table, child, of_the_child) = if let Some(child) = before.split_once("insert or update on table \"").and_then(|(_, rest)| quoted(rest)) {
        (child.clone(), child, true)
    } else {
        let parent = before.split_once("update or delete on table \"").and_then(|(_, rest)| quoted(rest))?;
        (parent, before.rsplit_once(" on table \"").and_then(|(_, rest)| quoted(rest))?, false)
    };
    let name = quoted_constraint(before)?;
    let found = database.schema_view(&child).and_then(|view| {
        let key = view.schema().foreign_keys.iter().find(|k| !k.is_deleted && k.name == name)?;
        Some((key.columns.clone(), key.parent_columns.clone(), key.parent_table.clone()))
    });
    let (columns, parent_columns, parent) = found.unwrap_or_default();
    let tail = if of_the_child {
        format!("is not present in table \"{parent}\"")
    } else {
        format!("is still referenced from table \"{child}\"")
    };
    let keys = match parent.is_empty() {
        true => Vec::new(),
        false => vec![(table, if of_the_child { columns } else { parent_columns })],
    };
    if told(database, reader, keys).await {
        return Some(None);
    }
    // (Of the engine's other words about a key, nothing.)
    Some(Some(if message.ends_with(&tail) { format!("{before}: key {tail}") } else { before.to_string() }))
}

/// Whether `reader` may read all of `keys`, each a table and its columns.
async fn told(database: &Arc<Database>, reader: &Reader<'_>, keys: Vec<(String, Vec<String>)>) -> bool {
    if keys.is_empty() {
        return false;
    }
    let Ok(rows) = privileges::load_settled(database, reader.tx).await else { return false };
    for (table, columns) in &keys {
        // (The session's own temporary tables are its to read.)
        if reader.own.contains(&table.as_str()) || privileges::allows(&rows, reader.role, table, "SELECT") {
            continue;
        }
        let granted = privileges::granted_columns(&rows, reader.role, table, "SELECT");
        // (An expression is no column a grant names.)
        if !columns.iter().all(|c| !expression_key::is_column(c) && granted.contains(c)) {
            return false;
        }
    }
    let who = Who { role: reader.role.to_string(), superuser: false };
    let tables = keys.into_iter().map(|(table, _)| table).collect();
    policies::held_among(database, &rows, tables, &[&who], reader.tx).await.is_ok_and(|held| held.is_empty())
}

/// The table of the key a 23505 or a 23P01 names, as the client knows it, and
/// whether it is a temporary one.
pub(super) fn table_of(database: &Arc<Database>, state: &SessionState, message: &str) -> Option<(String, bool)> {
    // (The message may tell a temporary table's key by its shown name by now.)
    let is_about = |row: &&FailingRow| {
        !row.table.is_empty()
            && (head(&row.message) == head(message)
                || crate::core::rql::temp_views::as_shown(&row.message).is_some_and(|shown| head(&shown) == head(message)))
    };
    let about = state.failing_row.as_deref().filter(is_about);
    let table = match about {
        Some(row) => row.table.clone(),
        None => {
            let name = quoted_constraint(message)?;
            let mut of = Vec::new();
            database.each_schema(|table, schema| {
                if !columns_of(schema, name).is_empty() {
                    of.push(table.to_string());
                }
            });
            of.pop().filter(|_| of.is_empty())?
        }
    };
    let temporary = state.temp_tables.iter().find(|t| t.real == table).map(|t| t.name.clone());
    let is_temporary = temporary.is_some();
    Some((crate::core::sql_scan::shown_spaces(&temporary.unwrap_or(table)).into_owned(), is_temporary))
}

/// `message`, a broken check's or a refused NULL's, with the row it is about as its DETAIL, as
/// much of it as the session's role is told; `None` where there is nothing to
/// tell.
pub(super) async fn with_its_row(database: &Arc<Database>, state: &mut SessionState, message: &str) -> Option<String> {
    // Told once: with the statement that wrote it, whoever runs that.
    let row = state.failing_row.take_if(|row| row.message == message)?;
    // (The client's own where no body's is: a row the engine writes for a
    // statement is that statement's.)
    let statement = Some(state.body_text.as_deref().unwrap_or(&state.error_text));
    let reader = (!state.principal.may_administer()).then(|| Reader::of(state));
    let row = Box::pin(shown_row(database, reader.as_ref(), &row, statement)).await?;
    let detail = &error_position::ROW_FOLLOWS;
    Some(format!("{message}{detail}{row}.)"))
}

/// The columns of `row` that `reader` is told (`None` is told them all), as
/// PostgreSQL writes them. `statement` is the text that wrote it.
pub(super) async fn shown_row(database: &Arc<Database>, reader: Option<&Reader<'_>>, row: &FailingRow, statement: Option<&str>) -> Option<String> {
    let schema = database.schema_view(&row.table);
    // A document kept in a table of its own is no value of the row, nor is
    // an encrypted one.
    if schema.as_ref().is_some_and(|view| view.schema().json_columns.iter().any(|c| !c.is_deleted))
        || (crate::core::column_crypto::active(database) && crate::core::column_crypto::touches(database, &format!("SELECT * FROM \"{}\"", row.table)))
    {
        return None;
    }
    let tx = reader.and_then(|r| r.tx);
    // A partition's row is told as the parent's, where the parent was
    // written.
    let by_name = statement.is_some_and(|s| lock_set::relation_references(s).iter().any(|r| r.name.eq_ignore_ascii_case(&row.table)));
    let parent = if !by_name && database.has_table(declared_partitions::PART_TABLE) {
        let tx = tx.unwrap_or(crate::core::mvcc::transaction::FROZEN_TX);
        declared_partitions::partition_of(database, &row.table, tx).await.ok()?
    } else {
        None
    };
    let mut row = std::borrow::Cow::Borrowed(row);
    if let Some(parent) = parent {
        let order: Vec<String> = match database.schema_view(&parent) {
            Some(view) => crate::core::rql::nullable::visible_fields(&view.schema().fields).into_iter().map(|f| f.name).collect(),
            None => return None,
        };
        let row = row.to_mut();
        row.columns.sort_by_key(|(name, _)| order.iter().position(|o| o.eq_ignore_ascii_case(name)));
        row.table = parent;
    }
    let Some(reader) = reader else { return row.shown() };
    let rows = privileges::load_settled(database, reader.tx).await.ok()?;
    let who = Who { role: reader.role.to_string(), superuser: false };
    let held = policies::held_among(database, &rows, std::iter::once(row.table.clone()).collect(), &[&who], reader.tx).await;
    if !held.is_ok_and(|held| held.is_empty()) {
        return None;
    }
    if reader.own.contains(&row.table.as_str()) || privileges::allows(&rows, reader.role, &row.table, "SELECT") {
        return row.shown();
    }
    let mut may = privileges::granted_columns(&rows, reader.role, &row.table, "SELECT");
    may.extend(row.written.iter().cloned());
    if let Some(statement) = statement {
        may.extend(privilege_statements::written_columns(database, statement, &row.table));
    }
    row.shown_of(|name| may.iter().any(|m| m.eq_ignore_ascii_case(name)))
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

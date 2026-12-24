//! Table columns of `regclass`, `regtype`, `regproc`, `regprocedure`,
//! `regrole` and `regnamespace`.
//!
//! Such a column is a `bigint` with a mark (`type_modifier`), as one of `oid`
//! is, and holds the oid: it is compared, sorted, grouped and indexed by that
//! in every storage, as PostgreSQL's is. An older binary, which knows no such
//! mark, reads the number. What the type adds is in the statement's text:
//! a value is written as its name where it is shown or made a text of, and a
//! name that is assigned as the oid it stands for. `reg_casts`, which runs
//! after this, reads the casts it writes.
//!
//! The oid of an object the database's own is made of its name here, where
//! PostgreSQL's stays: so [`renamed`] writes the new one where the old was.

use std::cell::Cell;

use rclite::Arc;

use super::enum_order::{self, Columns};
use super::type_modifier::{has_reg_columns, reg_type_of};
use super::wire_types;
use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};

type Refusal = (&'static str, String);

/// `sql` with those values written into it; `None` where it has none.
pub(crate) fn rewrite(database: &Database, sql: &str) -> Result<Option<String>, Refusal> {
    written(database, sql, !crate::pgwire::runs_for_another())
}

/// [`rewrite`] of a query that is run for another statement and shown to the
/// client all the same, as `COPY (…) TO` shows it.
pub(crate) fn shown(database: &Database, sql: &str) -> Result<Option<String>, Refusal> {
    written(database, sql, true)
}

/// Whether a name that starts with `reg` stands where a cast's type does, or
/// one of the `to_reg…` functions is called: not each `region` is read twice.
fn names_a_reg_type(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    bytes.windows(3).enumerate().any(|(at, word)| {
        if !word.eq_ignore_ascii_case(b"reg") {
            return false;
        }
        let head = &bytes[..at];
        if head.len() >= 3 && head[at - 3..].eq_ignore_ascii_case(b"to_") {
            return true;
        }
        let head = head.trim_ascii_end();
        let as_word = head.len() >= 2 && head[head.len() - 2..].eq_ignore_ascii_case(b"as");
        // `*/` for a comment before the type, `.` and `"` for `pg_catalog."regclass"`.
        as_word && head.len() < at || matches!(head.last(), Some(b':' | b'.' | b'"' | b'/'))
    })
}

fn written(database: &Database, sql: &str, shown: bool) -> Result<Option<String>, Refusal> {
    // A cast's value may also be assigned to a column of another type.
    let casts = || {
        contains_ignore_ascii_case(sql, b"reg") && names_a_reg_type(sql) && {
            let head = after_leading_comments(sql).trim_start();
            ["INSERT", "UPDATE", "MERGE", "WITH", "CREATE"].iter().any(|word| starts_with_keyword(head, word))
        }
    };
    let has_columns = has_reg_columns();
    if !has_columns && !casts() {
        return Ok(None);
    }
    let names = Cell::new(false);
    let table = |name: &str| -> Option<Columns> {
        let columns = wire_types::stored(database, name)?;
        if has_columns && columns.iter().any(|(_, ty)| ty.is_some_and(wire_types::is_stored)) {
            names.set(true);
        }
        Some(columns)
    };
    let mut read = enum_order::with_names(sql, &table, shown);
    if matches!(&read, Err(Some((_, message))) if message == enum_order::JOINED) {
        // With the join written out, its `*` is.
        let columns = |name: &str| -> Option<Vec<String>> {
            let view = database.schema_view(name)?;
            let shown = |f: &&crate::core::row::schema::SchemaField| !f.is_deleted && !super::nullable::is_hidden(&f.name);
            Some(view.schema().fields.iter().filter(shown).map(|f| f.name.clone()).collect())
        };
        if let Some(Ok(joined)) = super::join_using::rewrite_statement(sql, &columns) {
            read = enum_order::with_names(&joined, &table, shown).map(|text| Some(text.unwrap_or(joined)));
        }
    }
    let named = names.get();
    if named {
        // A read kept by its shape would send the numbers.
        super::prepared::note_rewritten();
    }
    let text = match read {
        Ok(text) => text,
        Err(Some(refusal)) => return Err(refusal),
        Err(None) if named => {
            let message = "this statement on a table with a column of regclass or another such type is not supported: write it more simply";
            return Err(("0A000", message.to_string()));
        }
        Err(None) => None,
    };
    let now = text.as_deref().unwrap_or(sql);
    Ok(of_table_as(database, now)?.or(text))
}

/// The query of a `CREATE TABLE … AS` with its casts read: `reg_casts` leaves
/// every other `CREATE`, whose text is kept.
fn of_table_as(database: &Database, sql: &str) -> Result<Option<String>, Refusal> {
    if !starts_with_keyword(after_leading_comments(sql).trim_start(), "CREATE") || !contains_ignore_ascii_case(sql, b"reg") {
        return Ok(None);
    }
    let Some(made) = super::ctas::parse(sql) else { return Ok(None) };
    let Some(query) = sql.get(made.query_span.clone()) else { return Ok(None) };
    let temporary = super::own_temporaries::holds;
    let read = super::reg_casts::rewrite_with_functions(
        query,
        &|name: &str| !temporary(name) && (database.schema_view(name).is_some() || database.views.contains(name)),
        &|name: &str| database.types.contains(name) || database.domains.contains(name),
        &|name: &str| database.functions.may_hold(name),
    )?;
    Ok(read.map(|query| format!("{}{query}{}", &sql[..made.query_span.start], &sql[made.query_span.end..])))
}

/// Refuses `expression`, a CHECK's, a default's or a generated column's, when
/// it reads a column of these types in another way than comparing it: the
/// engine would read the number where PostgreSQL has the name.
pub(crate) fn read_as_a_text(expression: &str, fields: &[crate::core::row::schema::SchemaField]) -> Result<(), String> {
    if !has_reg_columns() || !fields.iter().any(|f| !f.is_deleted && reg_type_of(f).is_some()) {
        return Ok(());
    }
    let columns: Columns = fields.iter().filter(|f| !f.is_deleted).map(|f| (f.name.clone(), wire_types::stored_of(f))).collect();
    let sql = format!("SELECT 1 FROM reg_checked WHERE {expression}");
    match enum_order::with_names(&sql, &|name| (name == "reg_checked").then(|| columns.clone()), false) {
        Ok(None) => Ok(()),
        Err(Some((_, message))) => Err(message),
        Ok(Some(_)) | Err(None) => {
            Err("an expression of a table that reads a column of regclass or another such type as a text, or a name as one, is not supported: compare it with the oid".to_string())
        }
    }
}

/// The type of the table `key` is of in the privileges' catalogue, and its
/// name: `@type:mood`, `@function:f`, or a relation's own.
fn renamed_type(key: &str) -> Option<(&'static str, &str)> {
    match key.strip_prefix('@') {
        None => Some(("regclass", key)),
        Some(rest) => match rest.split_once(':')? {
            ("type" | "domain", name) => Some(("regtype", name)),
            ("role", name) => Some(("regrole", name)),
            _ => None,
        },
    }
}

/// Follows a rename in the columns that hold the object's oid, in the same
/// transaction. `from` and `to` are the privileges' keys of it.
pub(crate) async fn renamed(database: &Arc<Database>, from: &str, to: &str, tx: Option<TxId>) -> Result<(), String> {
    if !has_reg_columns() {
        return Ok(());
    }
    let (Some((ty, from)), Some((_, to))) = (renamed_type(from), renamed_type(to)) else { return Ok(()) };
    use super::catalog_model::{index_oid, oid_of, table_parts};
    // A type, and a table's row, with the array of it.
    let types = || -> Vec<(i64, i64)> {
        let (from, to) = (super::user_types::oid_of(from), super::user_types::oid_of(to));
        vec![(from, to), (from + 1, to + 1)]
    };
    if ty == "regtype" {
        return swap(database, ty, &types(), tx).await;
    }
    let mut pairs = vec![(oid_of(from), oid_of(to))];
    if ty == "regclass" {
        swap(database, "regtype", &types(), tx).await?;
        // An index's oid is made of its table's name too.
        let indexes = table_parts(database, to).map(|(_, indexes, _)| indexes).unwrap_or_default();
        pairs.extend(indexes.iter().map(|i| (index_oid(from, &i.name), index_oid(to, &i.name))));
        // (One declared with its column is called after the table, and
        // follows it: `t_pkey`.)
        pairs.extend(indexes.iter().filter_map(|i| {
            let rest = i.name.strip_prefix(to)?.strip_prefix('_')?;
            Some((index_oid(from, &format!("{from}_{rest}")), index_oid(to, &i.name)))
        }));
    }
    swap(database, ty, &pairs, tx).await
}

/// Follows an index that `sql`, an `ALTER TABLE` that has run, gave another
/// name: by itself, or with the constraint it keeps.
pub(crate) async fn index_renamed(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<(), String> {
    use super::catalog_model::index_oid;
    use super::lexer_alter::{AlterAction, parse_alter_table_actions};
    if !has_reg_columns() {
        return Ok(());
    }
    for alter in parse_alter_table_actions(sql).unwrap_or_default() {
        let (AlterAction::RenameConstraint { from, to } | AlterAction::RenameIndex { from, to }) = &alter.action else { continue };
        let table = &alter.table_name;
        swap(database, "regclass", &[(index_oid(table, from), index_oid(table, to))], tx).await?;
    }
    Ok(())
}

/// Writes each second oid of `pairs` where a column of the type `ty` has the
/// first.
pub(crate) async fn swap(database: &Arc<Database>, ty: &str, pairs: &[(i64, i64)], tx: Option<TxId>) -> Result<(), String> {
    if !has_reg_columns() {
        return Ok(());
    }
    let mut writes = Vec::new();
    for table in database.table_names() {
        // (A parent's rows are its partitions'.)
        if database.declared_partitions.contains(&table) {
            continue;
        }
        let Some(view) = database.schema_view(&table) else { continue };
        for field in view.schema().fields.iter().filter(|f| !f.is_deleted && reg_type_of(f) == Some(ty)) {
            let column = super::views::quote_ident(&field.name);
            for (from, to) in pairs {
                writes.push(format!("UPDATE {} SET {column} = {to} WHERE {column} = {from}", super::views::quote_ident(&table)));
            }
        }
    }
    for sql in writes {
        super::privileges::run(database, &sql, tx).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str) -> Option<Columns> {
        let of = |ty: &str| wire_types::named(ty, false, false, "");
        (name == "s").then(|| {
            vec![
                ("id".to_string(), of("integer")),
                ("c".to_string(), wire_types::stored_as(2205)),
                ("p".to_string(), wire_types::stored_as(24)),
                ("w".to_string(), of("text")),
                ("o".to_string(), of("oid")),
            ]
        })
    }

    fn read(sql: &str) -> String {
        match enum_order::with_names(sql, &table, true) {
            Ok(text) => text.unwrap_or_else(|| "as it was".to_string()),
            Err(Some((code, message))) => format!("!{code} {message}"),
            Err(None) => "not read".to_string(),
        }
    }

    #[test]
    fn a_stored_value_is_shown_as_its_name() {
        for (sql, wanted) in [
            ("SELECT c FROM s", "SELECT __regclass_name(c) AS \"c\" FROM s"),
            ("SELECT s.p AS x FROM s", "SELECT __regproc_name(s.p) AS x FROM s"),
            ("SELECT c FROM s ORDER BY c", "SELECT c::regclass AS \"c\" FROM s ORDER BY c"),
            ("SELECT id FROM s WHERE c = 'x'::regclass", "as it was"),
            ("SELECT count(c), max(c) FROM s", "as it was"),
            ("SELECT id FROM s WHERE c::text = 'x'", "SELECT id FROM s WHERE __regclass_name(c)::text = 'x'"),
            ("SELECT c || 'x' FROM s", "SELECT __regclass_name(c) || 'x' FROM s"),
            ("SELECT concat(c, 1) FROM s", "SELECT concat(__regclass_name(c), 1) FROM s"),
            ("SELECT id FROM s WHERE c IN ('a', 'b')", "SELECT id FROM s WHERE c IN ('a'::regclass::oid, 'b'::regclass::oid)"),
            (
                "SELECT * FROM s",
                "SELECT \"s\".\"id\", __regclass_name(\"s\".\"c\") AS \"c\", __regproc_name(\"s\".\"p\") AS \"p\", \"s\".\"w\", \"s\".\"o\" FROM s",
            ),
            ("SELECT coalesce(c, 'a') AS x FROM s", "SELECT __regclass_name(coalesce(c, 'a'::regclass::oid)) AS x FROM s"),
            (
                "SELECT c FROM s UNION SELECT 'a'::regclass ORDER BY 1",
                "SELECT \"c\"::regclass AS \"c\" FROM (SELECT c FROM s UNION SELECT 'a'::regclass::oid) AS reg_parts ORDER BY 1",
            ),
            ("SELECT q.c FROM (SELECT c FROM s) q", "SELECT __regclass_name(q.c) AS \"c\" FROM (SELECT c FROM s) q"),
        ] {
            assert_eq!(read(sql), wanted, "{sql}");
        }
    }

    #[test]
    fn what_is_assigned_is_an_oid() {
        for (sql, wanted) in [
            ("INSERT INTO s VALUES (1, 'a', '-', 'b', 5)", "INSERT INTO s VALUES (1, 'a'::regclass::oid, 0, 'b', 5)"),
            ("INSERT INTO s (w, c) VALUES ('a', NULL), ('a'::regclass, 7)", "INSERT INTO s (w, c) VALUES ('a', NULL), ('a'::regclass::text, 7)"),
            ("INSERT INTO s (o, w) SELECT 'a'::regclass, c FROM s", "INSERT INTO s (o, w) SELECT 'a'::regclass::oid, __regclass_name(c) FROM s"),
            ("UPDATE s SET c = 'a', id = 1 WHERE id = 2", "UPDATE s SET c = 'a'::regclass::oid, id = 1 WHERE id = 2"),
            ("UPDATE s SET (id, p) = (1, 'now')", "UPDATE s SET (id, p) = (1, 'now'::regproc::oid)"),
            ("DELETE FROM s RETURNING c", "DELETE FROM s RETURNING __regclass_name(c) AS \"c\""),
            (
                "INSERT INTO s (c) VALUES ('a') ON CONFLICT (id) DO UPDATE SET c = excluded.c, w = 'a'::regclass",
                "INSERT INTO s (c) VALUES ('a'::regclass::oid) ON CONFLICT (id) DO UPDATE SET c = excluded.c, w = 'a'::regclass::text",
            ),
            ("CREATE TABLE n AS SELECT c, 'a'::regclass FROM s", "CREATE TABLE n AS SELECT c, 'a'::regclass::oid AS \"regclass\" FROM s"),
        ] {
            assert_eq!(read(sql), wanted, "{sql}");
        }
    }

    #[test]
    fn what_postgresql_has_not_is_refused() {
        for (sql, wanted) in [
            ("SELECT upper(c) FROM s", "!42883 function upper(regclass) does not exist"),
            ("SELECT c + 1 FROM s", "!42883 operator does not exist: regclass + integer"),
            ("SELECT id FROM s WHERE c LIKE 'x%'", "!42883 operator does not exist: regclass ~~ unknown"),
            ("SELECT c::numeric FROM s", "!42846 cannot cast type regclass to numeric"),
        ] {
            assert_eq!(read(sql), wanted, "{sql}");
        }
    }

    #[test]
    fn a_type_is_told_from_another_word() {
        for sql in [
            "insert into s select x::regclass",
            "update s set c = x :: REGTYPE",
            "insert into s select cast(x as\nregproc)",
            "insert into s select x::pg_catalog.regclass",
            "insert into s select to_regclass(x)",
        ] {
            assert!(super::names_a_reg_type(sql), "{sql}");
        }
        for sql in ["insert into region values (1)", "update s set reg = 1", "insert into s select gasreg from b", "re"] {
            assert!(!super::names_a_reg_type(sql), "{sql}");
        }
    }
}

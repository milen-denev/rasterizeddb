//! `ALTER TABLE … ALTER COLUMN g SET EXPRESSION AS (…)`: a generated column
//! computed from another expression, in the rows there are too.
//!
//! The rows are written again, as another type writes them
//! ([`rewrite_rows`]), and the column's value is computed as each is written.
//! What was said of the old values is asked of the new ones before the old
//! table is given up: `NOT NULL`, the `CHECK`s that read the column and the
//! unique keys over it.

use super::*;
use crate::core::rights;
use crate::core::mvcc::transaction::NO_TX;
use crate::core::row::row::{ColumnWritePayload, RowWrite};
use crate::core::row::schema::{SchemaField, TableSchema};
use crate::core::rql::generated::{self, GeneratedColumn};
use crate::core::rql::nullable;

/// The expression of a `SET EXPRESSION AS (…)`, the text behind the column's
/// name; `None` for another clause.
pub(crate) fn clause(detail: &str) -> Option<Result<&str, String>> {
    let after = |text: &'_ str, word: &str| {
        let text = text.trim_start();
        crate::core::sql_scan::starts_with_keyword(text, word).then(|| text.len() - word.len())
    };
    let rest = &detail[detail.len() - after(detail, "SET")?..];
    let rest = &rest[rest.len() - after(rest, "EXPRESSION")?..];
    let wanted = || "42601: syntax error: SET EXPRESSION is written SET EXPRESSION AS (expression)".to_string();
    let Some(left) = after(rest, "AS") else { return Some(Err(wanted())) };
    let text = rest[rest.len() - left..].trim();
    let whole = text.starts_with('(') && crate::core::sql_scan::matching_paren_at(text.as_bytes(), 0) == Some(text.len() - 1);
    if !whole || text[1..text.len() - 1].trim().is_empty() {
        return Some(Err(wanted()));
    }
    Some(Ok(text[1..text.len() - 1].trim()))
}

/// Gives the generated column `field` of `table` the expression `text`.
pub(super) async fn run(
    database: &Arc<Database>,
    table: &str,
    schema: &TableSchema,
    field: &SchemaField,
    text: &str,
    tx: TxId,
) -> Result<(), String> {
    let column = field.name.as_str();
    let Some(before) = schema.generated.iter().find(|g| !g.is_deleted && g.column.eq_ignore_ascii_case(column)) else {
        return Err(format!("55000: column \"{column}\" of relation \"{table}\" is not a generated column"));
    };
    if let Some(what) = held_by(database, table, schema, column) {
        return Err(format!(
            "0A000: ALTER COLUMN {column} SET EXPRESSION is not supported on \"{table}\" while {what}"
        ));
    }
    // A member of an older release passes over the clause, and would keep the
    // values of the old expression.
    #[cfg(feature = "sharding_raft")]
    crate::core::shard::members::may_set_expression(table)?;

    refused(text, schema)?;
    let mut entry = GeneratedColumn { column: before.column.clone(), expression: text.to_string(), written: None, is_deleted: false };

    if let Some((from, to)) = mistyped(database, table, column, text) {
        return Err(format!("42804: column \"{column}\" is of type {to} but default expression is of type {from}"));
    }

    // Kept as `ADD COLUMN … GENERATED` keeps it.
    entry.expression =
        freeze_words_over(entry.expression, Some(&field.literal_type()), &schema.fields, generated::MAX_EXPRESSION_LEN);
    let columns = crate::core::rql::stored_calls::Columns::of_a_table(schema);
    Box::pin(crate::core::rql::stored_calls::declare(database, &mut entry.expression, &mut entry.written, &columns, tx)).await?;
    if crate::core::rql::stored_calls::stored_len(&entry.expression, entry.written.as_deref()) > generated::MAX_EXPRESSION_LEN {
        return Err(format!("a generation expression may be at most {} characters", generated::MAX_EXPRESSION_LEN));
    }
    crate::core::rql::asked::note(&entry.written);
    // (What asks more than its row, with values in the place of that.)
    let stands = crate::core::rql::asked::stand_ins(database, entry.written.as_deref(), true, tx).await?;
    if stands.is_some() && !repeated::applies_an_entry(database, tx) {
        crate::core::rql::asked::may_be_declared(database, table)?;
    }
    generated::parse_expression(stands.as_deref().unwrap_or(&entry.expression), &schema.fields)
        .map_err(|e| format!("the generation expression of \"{column}\" cannot be compiled: {e}"))?;
    if *before == entry {
        return Ok(());
    }
    if let Some(what) = asks_of_it(database, schema, column) {
        return Err(format!(
            "0A000: ALTER COLUMN {column} SET EXPRESSION is not supported on \"{table}\" while {what} reads the column and calls a \
             function that reads a table, or names the session: drop it, and add it back"
        ));
    }
    // What it asks, for the rows there are.
    let mut texts = Vec::new();
    let mut _asked = Vec::new();
    if let Some(written) = entry.written.as_deref().filter(|_| stands.is_some()) {
        if repeated::repeats(database, table, tx) {
            return Err(format!(
                "0A000: ALTER COLUMN {column} SET EXPRESSION to a function that reads a table is not supported on \"{table}\" while it is \
                 replicated: every node would ask for itself"
            ));
        }
        let what = format!("generated column \"{column}\"");
        if let Some((text, kept)) = crate::core::rql::asked::for_rows(database, table, &what, written, true, tx).await? {
            texts.push((entry.column.clone(), text));
            _asked = kept;
        }
    }
    let said = texts.first().map_or(entry.expression.as_str(), |(_, text)| text.as_str());
    Box::pin(keys_hold(database, table, schema, field, said, tx)).await?;
    Box::pin(crate::core::rql::asked::filling(texts, rewrite_rows(database, table, tx, move |definition, versions| {
        if let Some(g) = definition.generated.iter_mut().find(|g| !g.is_deleted && g.column.eq_ignore_ascii_case(&entry.column)) {
            *g = entry.clone();
        }
        Ok(versions)
    })))
    .await
}

/// The check, or the index over an expression, that reads `column` and asks
/// more than its row (`rql::asked`): neither can be asked of the values the
/// rewrite is about to give.
fn asks_of_it(database: &Database, schema: &TableSchema, column: &str) -> Option<String> {
    let names: Vec<String> = schema.fields.iter().filter(|f| !f.is_deleted).map(|f| f.name.clone()).collect();
    let reads = |text: &str| crate::core::rql::check::columns_read(text, &names).iter().any(|c| c.eq_ignore_ascii_case(column));
    let asks = |expression: &str, written: &Option<String>| crate::core::rql::stored_calls::asks(database.id, expression, written.as_deref());
    if let Some(c) = schema.checks.iter().find(|c| !c.is_deleted && !c.not_valid && c.either(reads) && asks(&c.expression, &c.written)) {
        return Some(format!("check constraint \"{}\"", c.name));
    }
    let own = |g: &&GeneratedColumn| !g.is_deleted && !g.column.eq_ignore_ascii_case(column);
    schema
        .generated
        .iter()
        .filter(own)
        .any(|g| g.either(reads) && asks(&g.expression, &g.written))
        .then(|| "an index over an expression".to_string())
}

/// Asks of each foreign key that `field` of `table` is a side of whether it
/// holds once the column is computed from `text`: 23503 before a row is
/// written. The statement holds the other table against writes
/// (`alter_lock_set`).
async fn keys_hold(
    database: &Arc<Database>,
    table: &str,
    schema: &TableSchema,
    field: &SchemaField,
    text: &str,
    tx: TxId,
) -> Result<(), String> {
    use crate::core::rql::{catalog_model, foreign_key::ForeignKey, views::quote_ident};
    let column = field.name.as_str();
    let name = database.resolve_key(table).unwrap_or_else(|| table.to_string());
    let mut keys: Vec<(String, ForeignKey)> =
        schema.foreign_keys.iter().filter(|fk| fk.has_column(column)).map(|fk| (name.clone(), fk.clone())).collect();
    for (child, fk) in database.referencing_keys(&name) {
        if fk.has_parent_column(column) && !keys.iter().any(|(c, k)| c.eq_ignore_ascii_case(&child) && k.name == fk.name) {
            keys.push((child, fk));
        }
    }
    // (One added `NOT VALID` is not asked of the rows there are.)
    keys.retain(|(_, fk)| !fk.is_deleted && !fk.not_valid);
    if keys.is_empty() {
        return Ok(());
    }
    let value = if field.db_type == crate::core::db_type::DbType::STRING {
        format!("({text})")
    } else {
        let declared = catalog_model::columns_with_modifiers(database, &name)
            .and_then(|columns| columns.into_iter().find(|(n, ..)| n.eq_ignore_ascii_case(column)))
            .and_then(|(_, oid, typmod)| catalog_model::format_type(i64::from(oid), Some(i64::from(typmod))));
        let Some(declared) = declared else {
            return Err(format!("0A000: ALTER COLUMN {column} SET EXPRESSION is not supported on \"{table}\": a foreign key is on it"));
        };
        format!("CAST(({text}) AS {declared})")
    };
    let numbers = !matches!(field.db_type, crate::core::db_type::DbType::STRING | crate::core::db_type::DbType::UUID);
    // The values of a side of a key, each as its text.
    let read = |of: &str, side: &str| {
        let value = if of.eq_ignore_ascii_case(&name) && side.eq_ignore_ascii_case(column) { value.clone() } else { quote_ident(side) };
        format!("SELECT {value}::text FROM {} WHERE {value} IS NOT NULL", quote_ident(of))
    };
    for (child, fk) in keys {
        // (`held_by` refused a key of several columns.)
        let Some((own, parent)) = fk.single() else { continue };
        let mut sides = Vec::with_capacity(2);
        for (of, side) in [(&fk.parent_table, parent), (&child, own)] {
            let sql = read(of, side);
            let rows = repeated::as_of_now(database, tx, Box::pin(run_over_rows_held_here(of, &sql, database, tx)));
            // The other table is read as the engine checks a key, whoever may
            // read it. Not the side with the client's expression: that is
            // evaluated with the client's own rights.
            let rows = match of.eq_ignore_ascii_case(&name) {
                true => rows.await?,
                false => rights::engine_step(rights::Step::ForeignKeyDdl, rows).await?,
            };
            let mut texts = Vec::with_capacity(rows.len());
            for row in &rows {
                let Some(cell) = row.columns.first() else { continue };
                let text = String::from_utf8_lossy(cell.data.into_slice()).into_owned();
                // Equal numbers of other scales are one key, and the other
                // side of an integer's may be a NUMERIC.
                let key = if numbers { converted_numeric_text(&text, None)?.1 } else { text.clone() };
                texts.push((key, text));
            }
            sides.push(texts);
        }
        let held: std::collections::HashSet<&str> = sides[0].iter().map(|(key, _)| key.as_str()).collect();
        if let Some((_, shown)) = sides[1].iter().find(|(key, _)| !held.contains(key.as_str())) {
            return Err(format!(
                "insert or update on table \"{child}\" violates foreign key constraint \"{}\": key ({own})=({shown}) is not present in \
                 table \"{}\"",
                fk.name, fk.parent_table
            ));
        }
    }
    Ok(())
}

/// PostgreSQL's refusals of the generation expression `text`, as the client
/// wrote it, for a column of `schema`.
pub(super) fn refused(text: &str, schema: &TableSchema) -> Result<(), String> {
    if let Some((name, _)) = generated::words_of(text).iter().find(|(word, called)| {
        !called
            && schema
                .generated
                .iter()
                .any(|g| !g.is_deleted && !nullable::is_hidden(&g.column) && g.column.eq_ignore_ascii_case(word))
    }) {
        return Err(format!("42P17: cannot use generated column \"{name}\" in column generation expression"));
    }
    let names: Vec<&str> = schema.fields.iter().filter(|f| !f.is_deleted).map(|f| f.name.as_str()).collect();
    let entry = GeneratedColumn { column: String::new(), expression: text.to_string(), written: None, is_deleted: false };
    generated::validate(std::slice::from_ref(&entry), &names)
}

/// What `column`'s values are used for that would not follow them.
fn held_by(database: &Database, table: &str, schema: &TableSchema, column: &str) -> Option<String> {
    let names: Vec<String> = schema.fields.iter().filter(|f| !f.is_deleted).map(|f| f.name.clone()).collect();
    let reads = |text: &str| crate::core::rql::check::columns_read(text, &names).iter().any(|c| c.eq_ignore_ascii_case(column));
    // The key a collation or a search keeps in a column beside it; an index's
    // expression is computed with it, but for a table kept by column.
    let follows = |g: &GeneratedColumn| crate::core::rql::expression_key::is_column(&g.column) && !schema.special.is_column_only();
    if nullable::is_hidden(column)
        || schema.generated.iter().any(|g| !g.is_deleted && !g.column.eq_ignore_ascii_case(column) && !follows(g) && g.either(reads))
    {
        return Some("another column, or an index over an expression, is computed from it".to_string());
    }
    // One of a type whose equal values have several texts is not looked at
    // (`keys_hold`).
    let by_text = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)).is_some_and(|f| {
        use crate::core::db_type::DbType;
        matches!(f.db_type, DbType::I16 | DbType::I32 | DbType::I64 | DbType::DECIMAL | DbType::STRING | DbType::UUID) && f.text_typmod().is_none()
    });
    let own = schema.foreign_keys.iter().find(|fk| !fk.is_deleted && fk.has_column(column));
    if let Some(fk) = own.filter(|fk| !by_text || fk.is_composite()) {
        return Some(format!("foreign key \"{}\" is on it", fk.name));
    }
    let name = database.resolve_key(table);
    if let Some((child, fk)) = database
        .referencing_keys(name.as_deref().unwrap_or(table))
        .into_iter()
        .find(|(_, fk)| !fk.is_deleted && fk.has_parent_column(column) && (!by_text || fk.is_composite()))
    {
        return Some(format!("foreign key \"{}\" of \"{child}\" references it", fk.name));
    }
    if schema.json_columns.iter().any(|c| !c.is_deleted && c.column.eq_ignore_ascii_case(column)) {
        return Some("its documents are kept in a table of their own".to_string());
    }
    let places = database.partitioned_table(table).is_some_and(|t| {
        t.key_columns().map_or(true, |keys| keys.iter().any(|k| k.eq_ignore_ascii_case(column)))
    });
    places.then(|| "it is a partition key column".to_string())
}

/// The types of `text` and of `column`, where the first is certain and no
/// value of it can be assigned.
pub(crate) fn mistyped(database: &Database, table: &str, column: &str, text: &str) -> Option<(String, String)> {
    use crate::core::rql::{assignment, catalog_model};
    let to = catalog_model::column_types(database, table)?.into_iter().find(|(n, _)| n.eq_ignore_ascii_case(column))?.1;
    let from = assignment::declared_type(database, Some(&crate::core::rql::views::quote_ident(table)), text)?;
    if assignment::takes(from, to) {
        return None;
    }
    let from = if from == assignment::STRINGS_JOINED { 25 } else { from };
    let named = |oid| catalog_model::format_type(oid, None).unwrap_or_else(|| "unknown".into());
    Some((named(from), named(to)))
}

/// Asks of each row written again what the changed columns are held to.
pub(super) struct Judged {
    /// The table with the checks that read one of them alone.
    schema: TableSchema,
    keys: Vec<Key>,
}

struct Key {
    /// Its place among `schema.unique_keys`; `None` for a `UNIQUE` column.
    at: Option<usize>,
    fields: Vec<SchemaField>,
    nulls_equal: bool,
    seen: std::collections::HashSet<Vec<u8>>,
    /// The keys before it, of an exclusion constraint.
    met: crate::core::rql::exclusion::Met,
}

impl Judged {
    /// `None` when nothing is asked of `changed`. `keys`: whether the keys
    /// are looked at here (a column-only table's are, once all rows are
    /// written).
    pub(super) fn of(changed: &[String], schema: &TableSchema, keys: bool) -> Option<Self> {
        if changed.is_empty() {
            return None;
        }
        let is_changed = |name: &str| changed.iter().any(|c| c.eq_ignore_ascii_case(name));
        let names: Vec<String> = schema.fields.iter().filter(|f| !f.is_deleted).map(|f| f.name.clone()).collect();
        let reads = |text: &str| crate::core::rql::check::columns_read(text, &names).iter().any(|c| is_changed(c));
        let mut schema = schema.clone();
        // (One added `NOT VALID` is not asked of the rows there are.)
        schema.checks.retain(|c| {
            !c.is_deleted && !c.not_valid && (reads(&c.expression) || c.written.as_deref().is_some_and(&reads))
        });
        let mut over = Vec::new();
        if keys {
            let field = |name: &str| schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name)).cloned();
            for f in schema.fields.iter().filter(|f| !f.is_deleted && f.is_unique && is_changed(&f.name)) {
                over.push(Key { at: None, fields: vec![f.clone()], nulls_equal: false, seen: Default::default(), met: Default::default() });
            }
            for (at, k) in schema.unique_keys.iter().enumerate().filter(|(_, k)| !k.is_deleted) {
                // A partial index over other columns may take in other rows.
                if !k.columns.iter().any(|c| is_changed(c)) && !k.predicate.as_deref().is_some_and(&reads) {
                    continue;
                }
                let fields: Option<Vec<SchemaField>> = k.columns.iter().map(|c| field(c)).collect();
                if let Some(fields) = fields {
                    over.push(Key { at: Some(at), fields, nulls_equal: k.nulls_equal, seen: Default::default(), met: Default::default() });
                }
            }
        }
        (!schema.checks.is_empty() || !over.is_empty()).then_some(Judged { schema, keys: over })
    }

    /// Refuses `row`, a version whose deleter is `xmax`, when it breaks a
    /// check, or has a key a row before it has. A deleted one is not asked.
    pub(super) fn row(&mut self, row: &RowWrite, xmax: TxId, database: u64) -> Result<(), String> {
        if xmax != NO_TX {
            return Ok(());
        }
        let table = self.schema.name.as_str();
        check_constraints_hold(table, &self.schema, &row.columns_writing_data, database).map_err(|e| {
            let broken = self.schema.checks.iter().find(|c| e.contains(&format!("violates check constraint \"{}\"", c.name)));
            match broken {
                Some(c) => format!("check constraint \"{}\" of relation \"{table}\" is violated by some row", c.name),
                None => e,
            }
        })?;
        for key in &mut self.keys {
            if let Some(at) = key.at
                && self.schema.unique_keys[at].predicate.is_some()
                && !self.schema.unique_keys[at].covers(&as_read(row), &self.schema.fields)?
            {
                continue;
            }
            if let Some(at) = key.at
                && let Some(exclusion) = &self.schema.unique_keys[at].exclusion
            {
                use crate::core::rql::exclusion::broken_by;
                let Some(values) = values_of(&key.fields, &self.schema.fields, &row.columns_writing_data) else { continue };
                if let Some(before) = key.met.add(exclusion, &key.fields, values.clone())? {
                    let (constraint, generated) = (&self.schema.unique_keys[at], &self.schema.generated);
                    return Err(broken_by(constraint, table, &key.fields, generated, &values, &before));
                }
                continue;
            }
            let Some(value) = key_of(&key.fields, key.nulls_equal, &self.schema.fields, &row.columns_writing_data) else { continue };
            if !key.seen.insert(value) {
                let columns: Vec<String> = key.fields.iter().map(|f| f.name.clone()).collect();
                return Err(crate::core::rql::expression_key::shown_in(&held_twice(table, &columns), &self.schema.generated));
            }
        }
        Ok(())
    }
}

/// `row` as a later reader has it.
fn as_read(row: &RowWrite) -> crate::core::row::row::Row {
    let mut read = crate::core::row::row::Row::default();
    for payload in &row.columns_writing_data {
        read.columns.push(crate::core::row::row::Column {
            schema_id: crate::core::row::row::schema_id_of(payload.write_order as u64),
            data: payload.data.clone(),
            column_type: payload.column_type.clone(),
        });
    }
    read
}

/// The values a row has in `fields`; `None` with a NULL among them.
fn values_of(fields: &[SchemaField], all: &[SchemaField], row: &[ColumnWritePayload]) -> Option<Vec<Vec<u8>>> {
    let cell = |f: &SchemaField| row.iter().find(|c| c.write_order as u64 == f.write_order).map(|c| c.data.into_slice());
    let null = |f: &SchemaField| nullable::flag_field(&f.name, all).and_then(cell).is_some_and(nullable::flag_is_set);
    fields.iter().map(|f| if null(f) { None } else { cell(f).map(<[u8]>::to_vec) }).collect()
}

/// The key a row has over `fields`, equal for two rows exactly when the keys
/// are; `None` with a NULL among them, but for a key whose NULLs are equal.
fn key_of(fields: &[SchemaField], nulls_equal: bool, all: &[SchemaField], row: &[ColumnWritePayload]) -> Option<Vec<u8>> {
    let cell = |f: &SchemaField| row.iter().find(|c| c.write_order as u64 == f.write_order).map(|c| c.data.into_slice());
    let mut out = Vec::new();
    for field in fields {
        let null = nullable::flag_field(&field.name, all).and_then(cell).is_some_and(nullable::flag_is_set);
        if null && !nulls_equal {
            return None;
        }
        out.push(u8::from(null));
        if null {
            continue;
        }
        let value = cell(field)?;
        let start = out.len();
        if crate::core::index::key::encode_canonical(&field.db_type, value, &mut out).is_none() {
            out.truncate(start);
            out.extend_from_slice(&(value.len() as u32).to_le_bytes());
            out.extend_from_slice(value);
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::clause;

    #[test]
    fn the_expression_is_read_whole() {
        assert_eq!(clause("SET EXPRESSION AS (v + 1)"), Some(Ok("v + 1")));
        assert_eq!(clause("set expression as(f(v) || ')')"), Some(Ok("f(v) || ')'")));
        for other in ["SET NOT NULL", "TYPE INT", "DROP EXPRESSION", "SET EXPRESSIONS AS (v)"] {
            assert_eq!(clause(other), None, "{other}");
        }
        for broken in ["SET EXPRESSION (v)", "SET EXPRESSION AS v", "SET EXPRESSION AS (v) + 1", "SET EXPRESSION AS ()", "SET EXPRESSION"] {
            assert!(clause(broken).unwrap().unwrap_err().starts_with("42601"), "{broken}");
        }
    }
}

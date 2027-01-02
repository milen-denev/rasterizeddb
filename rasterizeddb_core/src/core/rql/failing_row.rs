//! The row an integrity error is about, kept beside the error's message from
//! where the row is known to where the error is told.
//!
//! PostgreSQL's DETAIL of a broken check is the row (`Failing row contains (1,
//! null, x).`), or the part of it that the session's role may read, and the
//! engine does not know the role. So its message names no value, and the row
//! waits here; an error that nobody asks for the row is told without it.

use crate::core::row::row::ColumnWritePayload;
use crate::core::row::schema::SchemaField;
use crate::core::rql::generated::GeneratedColumn;
use crate::core::rql::type_modifier::TextTypmod;
use crate::core::rql::{collation, expression_key, nullable};

/// The longest value told, in bytes, as in PostgreSQL.
const MOST_OF_A_VALUE: usize = 64;

/// What the row begins with in the DETAIL.
pub(crate) const CONTAINS: &str = "Failing row contains ";

/// How the engine ends the message about rows that share a key already.
pub(crate) const DUPLICATED: &str = " is duplicated";

#[derive(Debug, Clone, Default)]
pub(crate) struct FailingRow {
    /// The error's message, which tells whether an error is about this row.
    pub message: String,
    /// The table of the row, by its name in the catalogue.
    pub table: String,
    /// Its columns in order, `None` for a NULL. Empty where the message
    /// names all there is to tell.
    pub columns: Vec<(String, Option<String>)>,
    /// The columns the statement wrote, where that is known: their values
    /// are its writer's.
    pub written: Vec<String>,
}

impl FailingRow {
    /// `(1, null, x)`, as PostgreSQL writes a row to one who may read all of
    /// it; `None` without a column.
    pub(crate) fn shown(&self) -> Option<String> {
        (!self.columns.is_empty()).then(|| format!("({})", values(self.columns.iter())))
    }

    /// `(a, c) = (1, x)`, the columns that `told` lets through, with their
    /// names also where that is each of them; `None` without one.
    pub(crate) fn shown_of(&self, told: impl Fn(&str) -> bool) -> Option<String> {
        let of: Vec<&(String, Option<String>)> = self.columns.iter().filter(|(name, _)| told(name)).collect();
        if of.is_empty() {
            return None;
        }
        let values = values(of.iter().copied());
        let names = of.iter().map(|(name, _)| crate::core::sql_scan::shown_spaces(name).into_owned()).collect::<Vec<_>>().join(", ");
        Some(format!("({names}) = ({values})"))
    }
}

fn values<'a>(of: impl Iterator<Item = &'a (String, Option<String>)>) -> String {
    of.map(|(_, value)| value.as_deref().map_or_else(|| "null".into(), clipped)).collect::<Vec<_>>().join(", ")
}

fn clipped(value: &str) -> std::borrow::Cow<'_, str> {
    if value.len() <= MOST_OF_A_VALUE {
        return value.into();
    }
    let mut end = MOST_OF_A_VALUE;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &value[..end]).into()
}

/// A stored value as a client reads it; `None` for one that cannot be.
pub(crate) fn text_of(field: &SchemaField, bytes: &[u8]) -> Option<String> {
    let mut text = crate::pgwire::format_column_text_scaled(field.declared_type(), bytes, field.scale)?;
    // `character(n)`, kept without its blanks.
    if let Some(TextTypmod::Bpchar(n)) = field.text_typmod() {
        let blanks = (n as usize).saturating_sub(text.chars().count());
        text.extend(std::iter::repeat_n(' ', blanks));
    }
    Some(text)
}

/// Keeps the row of `payloads`, refused with `message`.
#[cold]
pub(crate) fn note(message: &str, table: &str, fields: &smallvec::SmallVec<[SchemaField; 20]>, payloads: &[ColumnWritePayload]) {
    note_with_nulls(message, table, fields, payloads, &[]);
}

/// [`note`] of a row that a NULL in a `NOT NULL` column refuses: `nulls` are
/// those, whose cells have no way to say it.
#[cold]
pub(crate) fn note_with_nulls(
    message: &str,
    table: &str,
    fields: &smallvec::SmallVec<[SchemaField; 20]>,
    payloads: &[ColumnWritePayload],
    nulls: &[&str],
) {
    let Some(statement) = crate::core::cancel::working_for() else { return };
    let cell = |write_order: u64| payloads.iter().find(|p| u64::from(p.write_order) == write_order).map(|p| p.data.into_slice());
    let columns: Option<Vec<(String, Option<String>)>> = nullable::visible_fields(fields)
        .iter()
        .map(|field| {
            let null = nulls.contains(&field.name.as_str())
                || nullable::flag_field(&field.name, fields)
                    .and_then(|flag| cell(flag.write_order))
                    .is_some_and(nullable::flag_is_set);
            let value = if null { None } else { Some(text_of(field, cell(field.write_order)?)?) };
            Some((field.name.clone(), value))
        })
        .collect();
    // (With a value that cannot be shown nothing is.)
    let columns = columns.unwrap_or_default();
    statement.keep_failing_row(FailingRow { message: message.to_string(), table: table.to_string(), columns, written: Vec::new() });
}

tokio::task_local! {
    /// The table and the place of the row that failed among the `VALUES` of
    /// its statement, where somebody asks ([`telling_tuples`]).
    static TUPLE: std::cell::RefCell<Option<(String, usize)>>;
}

/// Runs `run`, and which row of its statement failed last: a COPY's error
/// tells the line of the data (`pgwire::copy::place`).
pub(crate) async fn telling_tuples<T>(run: impl Future<Output = T>) -> (T, Option<(String, usize)>) {
    TUPLE
        .scope(std::cell::RefCell::new(None), async move {
            let ran = run.await;
            (ran, TUPLE.with(|tuple| tuple.borrow_mut().take()))
        })
        .await
}

/// The row at the place `at` of an `INSERT … VALUES` into `table` failed.
#[cold]
pub(crate) fn at_tuple(table: &str, at: usize) {
    let _ = TUPLE.try_with(|tuple| *tuple.borrow_mut() = Some((table.to_string(), at)));
}

/// Keeps a row whose values are texts already.
pub(crate) fn note_texts(message: &str, table: &str, columns: Vec<(String, Option<String>)>) {
    if let Some(statement) = crate::core::cancel::working_for() {
        statement.keep_failing_row(FailingRow { message: message.to_string(), table: table.to_string(), columns, written: Vec::new() });
    }
}

/// Keeps the table an error names by a constraint alone.
pub(crate) fn note_table(message: &str, table: &str) {
    if let Some(statement) = crate::core::cancel::working_for() {
        statement.keep_failing_row(FailingRow { message: message.to_string(), table: table.to_string(), ..Default::default() });
    }
}

/// The message about two rows of `table` that share the key of `name`, an
/// index or constraint that is to be: `could not create unique index "k":
/// key (a)=(1) is duplicated`. `cell` gives a field's value in one of them,
/// and `null` says that it has none there.
pub(crate) fn duplicated(
    name: &str,
    table: &str,
    schema: &[SchemaField],
    generated: &[GeneratedColumn],
    fields: &[SchemaField],
    null: impl Fn(&SchemaField) -> bool,
    cell: impl Fn(&SchemaField) -> Option<Vec<u8>>,
) -> String {
    let mut message = format!("could not create unique index \"{name}\"");
    let key: Option<Vec<(String, String)>> = fields
        .iter()
        .map(|field| {
            let of = field;
            // A companion holds its column's value folded: the column's own.
            let base = match collation::companion_of(&field.name) {
                Some((base, _)) => Some(schema.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(base))?),
                None => None,
            };
            let field = base.unwrap_or(field);
            let shown = if expression_key::is_column(&field.name) {
                expression_key::shown(&field.name, generated)
            } else {
                super::catalog_views::pg_ident(&field.name)
            };
            Some((shown, if null(of) { "null".to_string() } else { text_of(field, &cell(field)?)? }))
        })
        .collect();
    if let Some(key) = key {
        let (names, values): (Vec<String>, Vec<String>) = key.into_iter().unzip();
        message.push_str(&format!(": key ({})=({}){DUPLICATED}", names.join(", "), values.join(", ")));
    }
    note_table(&message, table);
    message
}

#[cfg(test)]
mod tests {
    use super::*;

    /// As PostgreSQL 18.7 writes them.
    #[test]
    fn a_row_is_shown_whole_or_by_its_columns() {
        let row = FailingRow {
            columns: vec![("id".into(), Some("1".into())), ("n".into(), None), ("t".into(), Some("é".repeat(40)))],
            ..Default::default()
        };
        assert_eq!(row.shown(), Some(format!("(1, null, {}...)", "é".repeat(32))));
        assert_eq!(row.shown_of(|c| c != "t").as_deref(), Some("(id, n) = (1, null)"));
        assert_eq!(row.shown_of(|_| true), Some(format!("(id, n, t) = (1, null, {}...)", "é".repeat(32))));
        assert_eq!(row.shown_of(|_| false), None);
        assert_eq!(FailingRow::default().shown(), None);
        assert_eq!(clipped(&"x".repeat(64)), "x".repeat(64));
        assert_eq!(clipped(&"x".repeat(65)), format!("{}...", "x".repeat(64)));
    }
}

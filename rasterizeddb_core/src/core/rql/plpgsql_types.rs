//! The types a PL/pgSQL variable is declared with by naming something else:
//! `t.c%TYPE` is that column's, `t%ROWTYPE` a row of the table.

use crate::core::database::Database;
use crate::core::row::schema::{SchemaField, TableSchema};

/// The names of `a.b."C d"`, each as the catalogue keeps it.
pub(crate) fn path(text: &str) -> Vec<String> {
    crate::core::sql_scan::split_top_level(text, b'.')
        .into_iter()
        .map(|part| {
            let part = part.trim();
            match part.strip_prefix('"').and_then(|p| p.strip_suffix('"')) {
                Some(quoted) => quoted.replace("\"\"", "\""),
                None => part.to_ascii_lowercase(),
            }
        })
        .collect()
}

/// The type a cast to the column `field` of `schema` names, its length or
/// its digits with it.
fn declared(field: &SchemaField, schema: &TableSchema) -> String {
    use crate::core::db_type::DbType;
    if field.db_type == DbType::ARRAY {
        return super::functions::column_type_name(field, schema);
    }
    if let Some(ty) = super::type_modifier::reg_type_of(field) {
        return ty.to_string();
    }
    let name = crate::core::introspect::declared_type(field, schema);
    match super::expr::cast_target(&name) {
        // The engine's own one-byte integer computes as `smallint`.
        Some(DbType::I8) => "smallint".to_string(),
        Some(_) => name.to_ascii_lowercase(),
        None => super::functions::column_type_name(field, schema),
    }
}

/// The visible columns of the table `name`, in order, each with its type.
pub(crate) fn table_columns(database: &Database, name: &str) -> Option<Vec<(String, String)>> {
    let view = database.schema_view(name)?;
    let schema = view.schema();
    let mut fields: Vec<&SchemaField> =
        schema.fields.iter().filter(|f| !f.is_deleted && !super::nullable::is_hidden(&f.name)).collect();
    fields.sort_by_key(|f| f.write_order);
    Some(fields.into_iter().map(|f| (f.name.clone(), declared(f, schema))).collect())
}

/// The type of the column `name` among `columns`.
pub(crate) fn type_in<'a>(columns: &'a [(String, String)], name: &str) -> Option<&'a str> {
    columns.iter().find(|(n, _)| n == name).or_else(|| columns.iter().find(|(n, _)| n.eq_ignore_ascii_case(name))).map(|(_, ty)| ty.as_str())
}

/// `body` with each `t.c%TYPE` of its declarations as that column's type, so
/// a body that is one expression can be put in where it is called; `None`
/// when it has none, or one that is no column of a table.
pub(crate) fn written(database: &Database, body: &str) -> Option<String> {
    if !body.contains('%') {
        return None;
    }
    let body = super::triggers::without_comments(body);
    let begin = super::join::find_keyword(&body, "BEGIN", 0)?;
    let bytes = body.as_bytes();
    let mut out = String::with_capacity(body.len());
    let (mut copied, mut i) = (0, 0);
    let mut found = false;
    while i < begin {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::string_literal_end(bytes, i, false).max(i + 1);
            continue;
        }
        let is_type = bytes[i] == b'%'
            && bytes.len() >= i + 5
            && bytes[i + 1..i + 5].eq_ignore_ascii_case(b"TYPE")
            && !bytes.get(i + 5).is_some_and(|b| crate::core::sql_scan::is_identifier_byte(*b));
        if !is_type {
            i += 1;
            continue;
        }
        let start = path_start(bytes, copied, i);
        let names = path(&body[start..i]);
        let [.., table, column] = names.as_slice() else { return None };
        let columns = table_columns(database, table)?;
        out.push_str(&body[copied..start]);
        out.push_str(type_in(&columns, column)?);
        found = true;
        i += 5;
        copied = i;
    }
    out.push_str(&body[copied..]);
    found.then_some(out)
}

/// Where the dotted name that ends at `end` starts, not before `from`.
fn path_start(bytes: &[u8], from: usize, end: usize) -> usize {
    let mut at = end;
    while at > from {
        match bytes[at - 1] {
            b'"' => match bytes[from..at - 1].iter().rposition(|b| *b == b'"') {
                Some(open) => at = from + open,
                None => return at,
            },
            b if b == b'.' || crate::core::sql_scan::is_identifier_byte(b) => at -= 1,
            _ => return at,
        }
    }
    at
}

#[cfg(test)]
mod tests {
    use super::{path, path_start};

    #[test]
    fn a_dotted_name_is_read_part_by_part() {
        assert_eq!(path("public.T.\"A b\""), ["public", "t", "A b"]);
        assert_eq!(path("t"), ["t"]);
        let text = "x \"My t\".c%TYPE";
        let end = text.find('%').unwrap();
        assert_eq!(&text[path_start(text.as_bytes(), 0, end)..end], "\"My t\".c");
        let text = "x t.c%TYPE";
        assert_eq!(&text[path_start(text.as_bytes(), 0, 5)..5], "t.c");
    }
}

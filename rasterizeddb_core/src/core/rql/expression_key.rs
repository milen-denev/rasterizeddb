//! A unique index on an expression: `CREATE UNIQUE INDEX i ON t (org, lower(name))`.
//!
//! It was refused ("a unique index on an expression is not supported"), and
//! a migration that stepped past it left the table accepting `Sales` beside
//! `sales`. There is no rewrite a client can make without a column of its
//! own to keep in step.
//!
//! The engine keeps that column for it. Each expression of the key becomes a
//! hidden stored generated column ([`PREFIX`], `rql::generated`), and the
//! index is the ordinary unique key over the plain columns and those. So
//! everything a key already does holds for it: rows there before the index
//! are checked when it is made, an `UPDATE` of an input recomputes the value
//! and is checked, a predicate (`WHERE deleted_at IS NULL`) still applies,
//! the key's B-tree serves it, and a block that rolls back takes the column
//! and the key with it.
//!
//! The column's name is the expression's hash, so two indexes over one
//! expression share one column, and making the index again adds nothing.
//! It stays out of `SELECT *` and of every catalogue (`nullable::is_hidden`);
//! where the key is shown (a duplicate's message, `pg_indexes`), the
//! expression stands in for it ([`shown`]).
//!
//! What it is not: an access path for `WHERE lower(name) = …`. The planner
//! does not match a query's expression to the column; only the uniqueness is
//! provided.

use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::rql::generated::GeneratedColumn;

/// What a hidden expression-key column's name begins with.
pub const PREFIX: &str = "__ux_";

/// True for the hidden column an expression of a unique index is kept in.
pub fn is_column(name: &str) -> bool {
    name.len() > PREFIX.len() && name.as_bytes()[..PREFIX.len()].eq_ignore_ascii_case(PREFIX.as_bytes())
}

/// `name` as a client should read it: the expression, for a hidden
/// expression-key column whose declaration is known; the name otherwise.
pub fn shown(name: &str, generated: &[GeneratedColumn]) -> String {
    if is_column(name)
        && let Some(expression) = crate::core::rql::generated::shown_for(name, generated)
    {
        return expression.into_owned();
    }
    name.to_string()
}

/// A message naming key columns, each expression's column as the expression
/// it holds.
pub fn shown_in(message: &str, generated: &[GeneratedColumn]) -> String {
    let mut out = message.to_string();
    for g in generated.iter().filter(|g| !g.is_deleted && is_column(&g.column)) {
        out = out.replace(&g.column, &g.shown());
    }
    out
}

/// The statements a `CREATE UNIQUE INDEX` over expressions runs as.
#[derive(Debug, PartialEq, Eq)]
pub struct Plan {
    /// One `ALTER TABLE … ADD COLUMN … GENERATED ALWAYS AS (…) STORED` per
    /// expression the table has no column for yet.
    pub adds: Vec<String>,
    /// The statement with each expression replaced by its column.
    pub statement: String,
}

/// The pieces of a `CREATE UNIQUE INDEX` statement.
struct Parts<'a> {
    /// Everything up to and including the list's `(`.
    head: &'a str,
    table: &'a str,
    items: Vec<&'a str>,
    /// From the list's `)` on.
    tail: &'a str,
}

fn parts(sql: &str) -> Option<Parts<'_>> {
    let trimmed = sql.trim().trim_end_matches(';');
    if !trimmed.get(..19).is_some_and(|h| h.eq_ignore_ascii_case("CREATE UNIQUE INDEX")) {
        return None;
    }
    let on_at = crate::core::rql::join::find_keyword(trimmed, "ON", 19)?;
    let mut rest_at = on_at + 2;
    let after_on = trimmed[rest_at..].trim_start();
    rest_at = trimmed.len() - after_on.len();
    if after_on.get(..5).is_some_and(|w| w.eq_ignore_ascii_case("ONLY ")) {
        let after_only = after_on[4..].trim_start();
        rest_at = trimmed.len() - after_only.len();
    }
    let rest = &trimmed[rest_at..];
    let open = rest.find('(')?;
    let mut head = rest[..open].trim();
    if let Some(using_at) = crate::core::rql::join::find_keyword(head, "USING", 0) {
        head = head[..using_at].trim();
    }
    // `public."user"`: the table is the last part (one namespace here).
    let last = match head.rfind('.') {
        Some(dot) if head[..dot].matches('"').count() % 2 == 0 => &head[dot + 1..],
        _ => head,
    };
    let table = last.trim().trim_matches('"');
    if table.is_empty() {
        return None;
    }
    let close = open + crate::core::rql::unique_key::list_close(&rest[open..])?;
    let items = crate::core::rql::unique_key::split_items(&rest[open + 1..close]);
    Some(Parts { head: &trimmed[..rest_at + open + 1], table, items, tail: &rest[close..] })
}

/// One item of the key's list without the words that order a B-tree
/// (`DESC`, `NULLS LAST`, `text_pattern_ops`), which change no equality.
fn without_modifiers(item: &str) -> &str {
    let mut text = item.trim();
    loop {
        let Some(space) = text.rfind(char::is_whitespace) else { return text };
        let word = &text[space + 1..];
        let upper = word.to_ascii_uppercase();
        let modifier = matches!(upper.as_str(), "ASC" | "DESC" | "NULLS" | "FIRST" | "LAST")
            || (upper.ends_with("_OPS") && word.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'));
        if !modifier {
            return text;
        }
        text = text[..space].trim_end();
    }
}

/// `text` without the parentheses that wrap all of it (`pg_dump` writes an
/// index expression as `(lower(email))`).
fn unwrapped(text: &str) -> &str {
    let mut text = text.trim();
    while text.starts_with('(') && crate::core::rql::unique_key::list_close(text) == Some(text.len() - 1) {
        text = text[1..text.len() - 1].trim();
    }
    text
}

/// Whether `item` is an expression, not a column with its modifiers.
fn is_expression(item: &str) -> bool {
    !item.trim().is_empty() && crate::core::rql::unique_key::key_column(item).is_err()
}

/// Whether `sql` is a `CREATE UNIQUE INDEX` with an expression in its key:
/// a statement [`plan`] has something to do for. Reads only the text.
pub fn is_statement(sql: &str) -> bool {
    if !sql.trim_start().get(..19).is_some_and(|h| h.eq_ignore_ascii_case("CREATE UNIQUE INDEX")) {
        return false;
    }
    parts(sql).is_some_and(|p| p.items.iter().any(|i| is_expression(i)))
}

/// `CREATE UNIQUE INDEX ON t (a, lower(b))` with the name PostgreSQL gives
/// the index (`t_a_lower_idx`) written in; `None` for one that has a name
/// and for any other statement. Unnamed, it was answered `CREATE INDEX` and
/// enforced nothing.
pub fn named(sql: &str) -> Option<String> {
    let parts = parts(sql)?;
    let on_at = crate::core::rql::join::find_keyword(parts.head, "ON", 19)?;
    let between = parts.head[19..on_at].trim();
    if !between.is_empty() && !between.eq_ignore_ascii_case("CONCURRENTLY") {
        return None;
    }
    let mut what: Vec<String> = Vec::with_capacity(parts.items.len());
    for item in &parts.items {
        let label = match crate::core::rql::unique_key::key_column(item) {
            Ok(column) => column.to_string(),
            // After its function, or `expr`.
            Err(_) => {
                let text = unwrapped(without_modifiers(item));
                let word = text.bytes().take_while(|b| b.is_ascii_alphanumeric() || *b == b'_').count();
                let call = word > 0 && text[word..].starts_with('(') && {
                    crate::core::rql::unique_key::list_close(&text[word..]) == Some(text.len() - word - 1)
                };
                if call { text[..word].to_ascii_lowercase() } else { "expr".to_string() }
            }
        };
        what.push(label);
    }
    let name = crate::core::rql::unique_key::name_with_label(&format!("{}_{}", parts.table, what.join("_")), "_idx");
    Some(format!(
        "{} \"{}\" {}{}{}",
        parts.head[..on_at].trim_end(),
        name.replace('"', "\"\""),
        &parts.head[on_at..],
        parts.items.join(","),
        parts.tail
    ))
}

/// The hidden column `expression` is kept in: [`PREFIX`] and a hash of the
/// expression as written, letters outside quotes folded and blanks dropped,
/// so `lower(name)` and `LOWER( name )` are one column. FNV-1a, which must
/// never change: the name is how a later index finds the column.
pub fn column_name(expression: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut quote: Option<char> = None;
    for c in expression.chars() {
        let folded = match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
                c
            }
            None if c == '\'' || c == '"' => {
                quote = Some(c);
                c
            }
            None if c.is_whitespace() => continue,
            None => c.to_ascii_lowercase(),
        };
        let mut buffer = [0u8; 4];
        for byte in folded.encode_utf8(&mut buffer).bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    format!("{PREFIX}{hash:016x}")
}

/// The type the hidden column is declared with, or why there is none.
fn column_type(expr: &crate::core::rql::expr::Expr) -> Result<&'static str, String> {
    let db_type = crate::core::rql::expr::static_type(expr);
    Ok(match db_type {
        DbType::STRING | DbType::CHAR => "TEXT",
        DbType::I8 | DbType::I16 => "SMALLINT",
        DbType::I32 => "INTEGER",
        DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 => "BIGINT",
        DbType::BOOL => "BOOLEAN",
        DbType::F32 => "REAL",
        DbType::F64 => "DOUBLE PRECISION",
        DbType::UUID => "UUID",
        DbType::DATE => "DATE",
        DbType::TIMESTAMP => "TIMESTAMP",
        DbType::DATETIME if crate::core::rql::expr::yields_timestamp(expr) => "TIMESTAMP",
        DbType::DATETIME => "TIMESTAMPTZ",
        DbType::DECIMAL => "NUMERIC",
        other => {
            return Err(format!(
                "a unique index on an expression of type {other:?} is not supported: its values have no equality a key can keep"
            ))
        }
    })
}

/// What `sql` runs as, when it is a `CREATE UNIQUE INDEX` with an expression
/// in its key and its table exists: `Ok(None)` for any other statement, and
/// for a table that does not exist (the statement's own error says so).
pub fn plan(database: &Database, sql: &str) -> Result<Option<Plan>, String> {
    let Some(parts) = parts(sql) else { return Ok(None) };
    if !parts.items.iter().any(|i| is_expression(i)) {
        return Ok(None);
    }
    let Some(view) = database.schema_view(parts.table) else { return Ok(None) };
    let schema = view.schema();
    let fields: Vec<crate::core::row::schema::SchemaField> = schema.fields.iter().filter(|f| !f.is_deleted).cloned().collect();
    let table = schema.name.clone();

    let mut adds: Vec<String> = Vec::new();
    let mut items: Vec<String> = Vec::with_capacity(parts.items.len());
    for item in &parts.items {
        if !is_expression(item) {
            items.push(item.trim().to_string());
            continue;
        }
        let expression = unwrapped(without_modifiers(item));
        // Read with the functions it calls put in; the column keeps the
        // client's text beside that (`stored_calls`), and is named after it.
        let resolved = crate::core::rql::stored_calls::current(Some(database.id), expression, Some(expression))
            .map_err(|e| format!("cannot read the index expression {expression}: {e}"))?;
        let volatile = |text: &str| {
            crate::core::rql::generated::is_volatile(text) || crate::core::rql::generated::moves_a_sequence(text)
        };
        if volatile(expression) || volatile(&resolved) {
            return Err(format!("functions in index expression must be marked IMMUTABLE: {expression}"));
        }
        let parsed = crate::core::rql::generated::parse_expression(&resolved, &fields)
            .map_err(|e| format!("cannot read the index expression {expression}: {e}"))?;
        let column = column_name(expression);
        if !items.iter().any(|i| i == &column) {
            let known = fields.iter().any(|f| f.name.eq_ignore_ascii_case(&column));
            let adding = adds.iter().any(|a| a.contains(&column));
            if !known && !adding {
                adds.push(format!(
                    "ALTER TABLE {} ADD COLUMN {} {} GENERATED ALWAYS AS ({}) STORED",
                    crate::core::rql::ctas::quote_ident(&table),
                    column,
                    column_type(&parsed)?,
                    expression
                ));
            }
        }
        items.push(column);
    }
    Ok(Some(Plan { adds, statement: format!("{}{}{}", parts.head, items.join(", "), parts.tail) }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_expression_in_the_key_is_told_from_a_column() {
        assert!(is_statement("CREATE UNIQUE INDEX i ON t (org, lower(name))"));
        assert!(is_statement("create unique index if not exists i on public.\"t\" using btree (org, (lower(name)))"));
        assert!(is_statement("CREATE UNIQUE INDEX i ON t (lower(name) text_pattern_ops) WHERE deleted_at IS NULL"));
        assert!(!is_statement("CREATE UNIQUE INDEX i ON t (org, name DESC NULLS LAST)"));
        assert!(!is_statement("CREATE UNIQUE INDEX i ON t (\"lower(name)\")"));
        assert!(!is_statement("CREATE INDEX i ON t (lower(name))"));
        // A predicate's call is not the key's.
        assert!(!is_statement("CREATE UNIQUE INDEX i ON t (name) WHERE lower(name) <> ''"));
    }

    #[test]
    fn one_expression_is_one_column_however_it_is_spelled() {
        let name = column_name("lower(name)");
        assert!(is_column(&name), "{name}");
        assert_eq!(name, column_name("LOWER( name )"));
        assert_eq!(name, column_name(unwrapped(without_modifiers("(lower(name)) DESC NULLS LAST"))));
        assert_ne!(name, column_name("upper(name)"));
        // A literal keeps its case and its blanks.
        assert_ne!(column_name("coalesce(a, 'X y')"), column_name("coalesce(a, 'x y')"));
        assert_ne!(column_name("coalesce(a, 'X y')"), column_name("coalesce(a, 'Xy')"));
        // Fixed: a later build has to find the column an earlier one made.
        assert_eq!(column_name("lower(name)"), "__ux_14ad19158b51b6b4");
    }

    #[test]
    fn the_statement_is_split_around_its_list() {
        let p = parts("CREATE UNIQUE INDEX IF NOT EXISTS i ON ONLY public.t USING btree (org, lower(name)) WHERE (a IS NULL);").unwrap();
        assert_eq!(p.table, "t");
        assert_eq!(p.items, vec!["org", " lower(name)"]);
        assert_eq!(p.head, "CREATE UNIQUE INDEX IF NOT EXISTS i ON ONLY public.t USING btree (");
        assert_eq!(p.tail, ") WHERE (a IS NULL)");
    }

    #[test]
    fn a_hidden_column_is_shown_as_its_expression() {
        let column = column_name("lower(name)");
        let generated = vec![GeneratedColumn { column: column.clone(), expression: "lower(name)".to_string(), written: None, is_deleted: false }];
        assert_eq!(shown(&column, &generated), "lower(name)");
        // One that calls a function, as its client wrote it.
        let calling = column_name("f(name)");
        let generated = vec![
            generated[0].clone(),
            GeneratedColumn {
                column: calling.clone(),
                expression: "CAST((name || '!') AS text)".to_string(),
                written: Some("f(name)".to_string()),
                is_deleted: false,
            },
        ];
        assert_eq!(shown(&calling, &generated), "f(name)");
        assert_eq!(shown_in(&format!("key ({calling})"), &generated), "key (f(name))");
        assert_eq!(shown("org", &generated), "org");
        assert_eq!(shown(&column, &[]), column);
    }
}

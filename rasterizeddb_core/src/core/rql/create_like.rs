//! `CREATE TABLE t (LIKE s [INCLUDING … | EXCLUDING …] …)`.
//!
//! PostgreSQL copies the columns of `s` into the new table: their names,
//! types and NOT NULL constraints always, and what each `INCLUDING` names
//! besides (defaults, generated expressions, identity, CHECK constraints,
//! indexes). `LIKE` was read as a column called `like` of a type called
//! `s` ("column type 'S' is not supported yet"), and an `INCLUDING` after it
//! was a syntax error.
//!
//! Done as text: each `LIKE` element is replaced by the column definitions
//! and table constraints it stands for, and the indexes that are no
//! constraint come back as `CREATE INDEX` statements to run after the table
//! is made. Comments, statistics, storage and compression settings are
//! accepted and not copied.

use crate::core::database::Database;
use crate::core::rql::catalog_model::{format_type, table_parts};
use crate::core::rql::collation;
use crate::core::rql::lexer_ct::split_definitions;
use crate::core::rql::views::quote_ident;

/// What one `LIKE` copies beyond the columns, their types and NOT NULL.
#[derive(Clone, Copy, Default, Debug, PartialEq)]
struct Copied {
    defaults: bool,
    generated: bool,
    identity: bool,
    constraints: bool,
    indexes: bool,
}

/// The tables the `LIKE` elements of `sql` read, as they are written there;
/// one that does not parse is [`expand`]'s to refuse.
pub(crate) fn sources(sql: &str) -> Vec<String> {
    let Some((_, open, close)) = element_list(sql) else { return Vec::new() };
    split_definitions(&sql[open + 1..close]).iter().filter_map(|e| like_element(e)?.ok()).map(|(name, _)| name).collect()
}

/// What is kept of the tables a `LIKE` reads beside their schemas.
#[derive(Default)]
pub(crate) struct Beside {
    unenforced: Vec<(String, crate::core::rql::unenforced::Kept)>,
    forms: Vec<crate::core::rql::index_forms::Kept>,
    declared: Vec<crate::core::rql::declared_indexes::Declared>,
}

/// [`Beside`] for the `LIKE`s of `sql`: nothing for one that has none, or
/// that copies neither constraints nor indexes.
pub(crate) async fn beside(database: &rclite::Arc<Database>, sql: &str, tx: Option<crate::core::mvcc::transaction::TxId>) -> Beside {
    let Some((_, open, close)) = element_list(sql) else { return Beside::default() };
    let copies = |of: &dyn Fn(&Copied) -> bool| {
        split_definitions(&sql[open + 1..close]).iter().any(|e| matches!(like_element(e), Some(Ok((_, copied))) if of(&copied)))
    };
    let (constraints, indexes) = (copies(&|c| c.constraints), copies(&|c| c.indexes));
    let mut out = Beside::default();
    if constraints {
        out.unenforced = Box::pin(crate::core::rql::unenforced::load(database, tx)).await;
    }
    if indexes {
        out.forms = Box::pin(crate::core::rql::index_forms::load(database, tx)).await;
        out.declared = Box::pin(crate::core::rql::declared_indexes::load(database, tx)).await;
    }
    out
}

/// The `CREATE TABLE` that `sql` stands for once each `LIKE` is written out,
/// with the statements to run after it; `None` for a statement with no
/// `LIKE` element. `source` names the table a `LIKE` reads (a session's
/// temporary table by its stored name).
pub(crate) fn expand(
    database: &Database,
    sql: &str,
    source: &dyn Fn(&str) -> String,
    beside: &Beside,
) -> Option<Result<(String, Vec<String>), (&'static str, String)>> {
    let (head, open, close) = element_list(sql)?;
    let elements = split_definitions(&sql[open + 1..close]);
    if !elements.iter().any(|e| like_element(e).is_some()) {
        return None;
    }
    let table = table_name(head)?;
    let mut out: Vec<String> = Vec::with_capacity(elements.len());
    let mut after = Vec::new();
    for element in &elements {
        let Some(like) = like_element(element) else {
            out.push(element.trim().to_string());
            continue;
        };
        let (name, copied) = match like {
            Ok(like) => like,
            Err(message) => return Some(Err(("42601", message))),
        };
        let stored = source(&name);
        let Some((columns, indexes, constraints)) = table_parts(database, &stored) else {
            return Some(Err(("42P01", format!("relation \"{name}\" does not exist"))));
        };
        // An enum's or a domain's column by its type's name, which the
        // statement written out here is read again for: by its stored type
        // it was a plain text, open to every value and in the order of its
        // letters.
        let named: Vec<(String, String)> = crate::core::rql::user_types::enum_columns(database)
            .into_iter()
            .chain(crate::core::rql::domains::domain_columns(database))
            .filter(|(table, _, _)| *table == stored)
            .map(|(_, column, ty)| (column, crate::core::rql::user_types::display_name(&ty)))
            .collect();
        let fields = database.schema_view(&stored).map(|view| view.schema().fields.clone()).unwrap_or_default();
        for column in &columns {
            let stored_type = format_type(column.type_oid, Some(column.typmod));
            let own = named.iter().find(|(c, _)| c.eq_ignore_ascii_case(&column.name)).map(|(_, ty)| {
                let array = stored_type.as_deref().is_some_and(|t| t.ends_with("[]"));
                if array { format!("{ty}[]") } else { ty.clone() }
            });
            // A type of a client's own says how it compares.
            let strength = match own {
                None => collation::order_of(&column.name, &fields),
                Some(_) => collation::Strength::Binary,
            };
            let Some(written) = own.or(stored_type) else {
                return Some(Err(("0A000", format!("the type of column \"{}\" of \"{name}\" cannot be copied", column.name))));
            };
            let mut definition = format!("{} {written}", quote_ident(&column.name));
            // How it compares goes with the type, as in PostgreSQL.
            if strength != collation::Strength::Binary {
                definition.push_str(&format!(" COLLATE {}", strength.name()));
            }
            if !column.identity.is_empty() && copied.identity {
                definition.push_str(if column.identity == "a" {
                    " GENERATED ALWAYS AS IDENTITY"
                } else {
                    " GENERATED BY DEFAULT AS IDENTITY"
                });
            } else if !column.generated.is_empty() {
                if copied.generated
                    && let Some(expression) = &column.default
                {
                    definition.push_str(&format!(" GENERATED ALWAYS AS ({expression}) STORED"));
                }
            } else if copied.defaults
                && let Some(expression) = &column.default
            {
                definition.push_str(&format!(" DEFAULT {expression}"));
            }
            if column.not_null {
                if let Some(own) = constraints.iter().find(|c| c.contype == "n" && c.keys.contains(&column.attnum)) {
                    definition.push_str(&format!(" CONSTRAINT {}", quote_ident(&own.name)));
                }
                definition.push_str(" NOT NULL");
            }
            out.push(definition);
        }
        // (A temporary table's constraints are named after its real name.)
        let shown = |own: &str| match name == stored {
            true => own.to_string(),
            false => crate::core::rql::own_temporaries::as_written(own, &name, &stored),
        };
        if copied.constraints {
            for check in constraints.iter().filter(|c| c.contype == "c" && !crate::core::rql::catalog_model::is_type_check(&c.name)) {
                out.push(format!("CONSTRAINT {} {}", quote_ident(&shown(&check.name)), check.definition));
            }
            for (_, kept) in beside.unenforced.iter().filter(|(of, kept)| *of == stored && kept.is_check()) {
                after.push(format!("ALTER TABLE {table} ADD CONSTRAINT {} {}", quote_ident(&shown(&kept.name)), kept.definition));
            }
        }
        if copied.indexes {
            // With the columns each includes, and its predicate as written.
            let has = |column: &str| columns.iter().any(|c| c.name == column);
            let whole = |name: &str, definition: &str| match beside.forms.iter().find(|f| f.table == stored && f.name == name) {
                Some(form) => form.applied(definition, &has),
                None => definition.to_string(),
            };
            for constraint in constraints.iter().filter(|c| matches!(c.contype, "p" | "u" | "x")) {
                // Named as the new table's own, as PostgreSQL names them.
                out.push(whole(&constraint.name, &constraint.definition));
            }
            let constrained = |index: i64| constraints.iter().any(|c| c.index == index && matches!(c.contype, "p" | "u" | "x"));
            for index in indexes.iter().filter(|i| !constrained(i.oid)) {
                let Some(on) = index.definition.find(" ON public.") else { continue };
                let Some(using) = index.definition[on..].find(" USING ") else { continue };
                // `CREATE [UNIQUE] INDEX name ON public.s USING …`, unnamed
                // and on the new table.
                let unique = if index.unique { "UNIQUE " } else { "" };
                after.push(format!("CREATE {unique}INDEX ON {table}{}", whole(&index.name, &index.definition[on + using..])));
            }
            for index in beside.declared.iter().filter(|d| d.table == stored) {
                let when = index.predicate.as_ref().map(|p| format!(" WHERE {p}")).unwrap_or_default();
                after.push(format!("CREATE INDEX ON {table}{}", whole(&index.name, &format!(" USING btree ({}){when}", index.items))));
            }
        }
    }
    Some(Ok((format!("{}({}){}", &sql[..open], out.join(", "), &sql[close + 1..]), after)))
}

/// `CREATE [TEMP …] TABLE [IF NOT EXISTS] name`, and where the bracketed
/// element list opens and closes.
fn element_list(sql: &str) -> Option<(&str, usize, usize)> {
    let trimmed = sql.trim_start();
    if !crate::core::sql_scan::starts_with_keyword(trimmed, "CREATE") {
        return None;
    }
    let table = crate::core::rql::join::find_keyword(sql, "TABLE", 0)?;
    let open = table + sql[table..].find('(')?;
    // `CREATE TABLE t AS (SELECT …)` has no element list.
    if crate::core::rql::join::find_keyword(&sql[..open], "AS", table).is_some() {
        return None;
    }
    let close = crate::core::rql::expr::matching_paren(sql, open)?;
    Some((&sql[table + "TABLE".len()..open], open, close))
}

/// The new table's name as written, from what follows `TABLE`.
fn table_name(head: &str) -> Option<String> {
    let mut rest = head.trim();
    for word in ["IF", "NOT", "EXISTS"] {
        if crate::core::sql_scan::starts_with_keyword(rest, word) {
            rest = rest[word.len()..].trim_start();
        }
    }
    (!rest.is_empty()).then(|| rest.to_string())
}

/// `LIKE name [INCLUDING x | EXCLUDING x]…`: the name, unquoted, and what
/// it copies; `None` for any other element.
fn like_element(element: &str) -> Option<Result<(String, Copied), String>> {
    let element = element.trim();
    if !crate::core::sql_scan::starts_with_keyword(element, "LIKE") {
        return None;
    }
    let rest = element[4..].trim_start();
    // A column called `like` (`"like" int` is quoted; `like int` is not
    // PostgreSQL's either): the next word is a table's name.
    let (name, rest) = match rest.strip_prefix('"') {
        Some(quoted) => {
            let end = quoted.find('"')?;
            (quoted[..end].to_string(), &quoted[end + 1..])
        }
        None => {
            let end = rest.find(|c: char| c.is_whitespace()).unwrap_or(rest.len());
            let name = &rest[..end];
            // `public.s`: one namespace here.
            let name = name.rsplit('.').next().unwrap_or(name);
            (name.to_ascii_lowercase(), &rest[end..])
        }
    };
    let mut copied = Copied::default();
    let words: Vec<String> = rest.split_whitespace().map(|w| w.to_ascii_uppercase()).collect();
    let mut i = 0;
    while i < words.len() {
        let include = match words[i].as_str() {
            "INCLUDING" => true,
            "EXCLUDING" => false,
            other => return Some(Err(format!("syntax error at or near \"{}\"", other.to_ascii_lowercase()))),
        };
        let Some(option) = words.get(i + 1) else {
            return Some(Err("syntax error at end of input".to_string()));
        };
        match option.as_str() {
            "DEFAULTS" => copied.defaults = include,
            "GENERATED" => copied.generated = include,
            "IDENTITY" => copied.identity = include,
            "CONSTRAINTS" => copied.constraints = include,
            "INDEXES" => copied.indexes = include,
            "ALL" => {
                copied = if include {
                    Copied { defaults: true, generated: true, identity: true, constraints: true, indexes: true }
                } else {
                    Copied::default()
                }
            }
            "COMMENTS" | "COMPRESSION" | "STATISTICS" | "STORAGE" => {}
            other => return Some(Err(format!("syntax error at or near \"{}\"", other.to_ascii_lowercase()))),
        }
        i += 2;
    }
    Some(Ok((name, copied)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn like_elements_and_their_options() {
        let all = Copied { defaults: true, generated: true, identity: true, constraints: true, indexes: true };
        assert_eq!(like_element("LIKE part"), Some(Ok(("part".to_string(), Copied::default()))));
        assert_eq!(like_element(" like public.Part INCLUDING ALL"), Some(Ok(("part".to_string(), all))));
        assert_eq!(like_element("LIKE \"Part\" including all excluding indexes"), Some(Ok(("Part".to_string(), Copied { indexes: false, ..all }))));
        assert_eq!(
            like_element("LIKE s INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING COMMENTS"),
            Some(Ok(("s".to_string(), Copied { defaults: true, constraints: true, ..Copied::default() })))
        );
        assert!(matches!(like_element("LIKE s INCLUDING"), Some(Err(_))));
        assert!(matches!(like_element("LIKE s INCLUDING EVERYTHING"), Some(Err(_))));
        assert_eq!(like_element("likely int"), None);
        assert_eq!(like_element("k int"), None);
    }

    #[test]
    fn the_element_list_and_the_new_name() {
        let sql = "CREATE TABLE IF NOT EXISTS n (LIKE s, x int) WITH (fillfactor = 90)";
        let (head, open, close) = element_list(sql).unwrap();
        assert_eq!(table_name(head).as_deref(), Some("n"));
        assert_eq!(&sql[open + 1..close], "LIKE s, x int");
        assert_eq!(sources("CREATE TABLE n (x int, LIKE public.S INCLUDING ALL, like \"T\")"), vec!["s", "T"]);
        assert!(sources("CREATE TABLE n (x int)").is_empty());
        assert!(element_list("CREATE TABLE n AS (SELECT 1)").is_none());
        assert!(element_list("SELECT 1").is_none());
        assert_eq!(table_name(element_list("create temp table \"N\" (like s)").unwrap().0).as_deref(), Some("\"N\""));
    }
}

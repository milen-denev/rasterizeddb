//! What a word in the editor may complete to, by where it stands.
//!
//! After `FROM` only a relation can follow; after `o.` only a column of what
//! `o` names; elsewhere the columns of the tables the statement reads come
//! before the rest of the schema. The statement is read by its tokens rather
//! than parsed: it is being typed, and does not parse yet.

use std::collections::HashSet;

use crate::sqllex::{self, Kind, Located};

/// The names the console knows.
#[derive(Debug, Clone, Default)]
pub struct Known {
    /// Every relation, with its columns when they are loaded.
    pub tables: Vec<(String, Vec<String>)>,
}

impl Known {
    fn columns(&self, table: &str) -> Option<&[String]> {
        self.tables.iter().find(|(name, _)| name.eq_ignore_ascii_case(table)).map(|(_, columns)| columns.as_slice())
    }
}

/// Functions worth offering; the server has many more, and a list of all of
/// them would bury the columns.
const FUNCTIONS: &[&str] = &[
    "abs", "array_agg", "avg", "bool_and", "bool_or", "coalesce", "concat", "count", "current_date",
    "current_timestamp", "date_trunc", "extract", "first_value", "generate_series", "greatest", "json_agg",
    "jsonb_agg", "jsonb_build_object", "lag", "last_value", "lead", "least", "length", "lower", "max", "min",
    "now", "nullif", "percentile_cont", "rank", "regexp_replace", "replace", "round", "row_number", "split_part",
    "string_agg", "substring", "sum", "to_char", "to_timestamp", "trim", "upper",
];

/// The words neither server takes as a bare name. Far fewer than the words
/// the editor colours: `status` and `name` are keywords there and columns
/// everywhere.
const RESERVED: &[&str] = &[
    "all", "analyse", "analyze", "and", "any", "array", "as", "asc", "asymmetric", "authorization", "between",
    "binary", "both", "case", "cast", "check", "collate", "collation", "column", "concurrently", "constraint",
    "create", "cross", "current_catalog", "current_date", "current_role", "current_schema", "current_time",
    "current_timestamp", "current_user", "default", "deferrable", "delete", "desc", "distinct", "do", "else", "end",
    "except", "exists", "false", "fetch", "for", "foreign", "freeze", "from", "full", "grant", "group", "having",
    "ilike", "in", "index", "initially", "inner", "insert", "intersect", "into", "is", "isnull", "join", "lateral",
    "leading", "left", "like", "limit", "localtime", "localtimestamp", "natural", "not", "notnull", "null",
    "offset", "on", "only", "or", "order", "outer", "over", "overlaps", "placing", "primary", "references",
    "returning", "right", "select", "session_user", "set", "similar", "some", "symmetric", "system_user", "table",
    "tablesample", "then", "to", "trailing", "true", "union", "unique", "update", "user", "using", "values",
    "variadic", "verbose", "when", "where", "window", "with",
];

/// A name as it is written in SQL: quoted when it would not read back as
/// itself.
pub fn written(name: &str) -> String {
    let plain = name.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
        && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && RESERVED.binary_search(&name).is_err();
    if plain { name.to_string() } else { crate::dialect::quote_ident(name) }
}

/// The relations a statement names, each with what it is called there.
fn relations(tokens: &[(&str, Located)]) -> Vec<(String, String)> {
    let name = |at: usize| -> Option<String> {
        let (text, token) = tokens.get(at)?;
        match token.token.kind {
            Kind::Quoted => Some(sqllex::identifier(Kind::Quoted, text)),
            Kind::Word if !sqllex::is_keyword(&text.to_ascii_uppercase()) => Some(text.to_lowercase()),
            _ => None,
        }
    };
    let mut out = Vec::new();
    for at in 0..tokens.len() {
        let word = tokens[at].0.to_ascii_uppercase();
        if !matches!(word.as_str(), "FROM" | "JOIN" | "UPDATE" | "INTO") {
            continue;
        }
        let mut next = at + 1;
        while let Some(mut table) = name(next) {
            next += 1;
            // The schema, if one is written.
            while tokens.get(next).is_some_and(|t| t.0 == ".") {
                let Some(inner) = name(next + 1) else { break };
                table = inner;
                next += 2;
            }
            if tokens.get(next).is_some_and(|t| t.0.eq_ignore_ascii_case("AS")) {
                next += 1;
            }
            let alias = name(next);
            if alias.is_some() {
                next += 1;
            }
            out.push((table.clone(), alias.unwrap_or(table)));
            // `FROM a, b`
            if word == "FROM" && tokens.get(next).is_some_and(|t| t.0 == ",") {
                next += 1;
            } else {
                break;
            }
        }
    }
    out
}

/// What the word ending at `byte` of `text` may become, best first, as it is
/// to be written.
pub fn suggest(text: &str, byte: usize, known: &Known) -> Vec<String> {
    let before = &text[..byte];
    let prefix_at = before
        .char_indices()
        .rev()
        .take_while(|(_, c)| c.is_alphanumeric() || *c == '_')
        .last()
        .map_or(byte, |(at, _)| at);
    let prefix = before[prefix_at..].to_lowercase();

    let lexed = sqllex::lex(text);
    let place = |t: &Located| sqllex::byte_at(text, t.line, t.token.start);
    let end = |t: &Located| sqllex::byte_at(text, t.line, t.token.end);
    // Nothing is completed inside a string or a comment.
    if lexed.tokens.iter().any(|t| {
        matches!(t.token.kind, Kind::String | Kind::Comment) && place(t) < byte && byte <= end(t)
    }) {
        return Vec::new();
    }

    // The statement: between the `;` before and the one after.
    let mut tokens: Vec<(&str, Located)> = Vec::new();
    let mut ahead = 0;
    for token in lexed.tokens.iter().filter(|t| t.token.kind != Kind::Comment) {
        let is_end = token.token.kind == Kind::Punct && lexed.text(token) == ";";
        if is_end && place(token) >= byte {
            break;
        }
        if is_end {
            tokens.clear();
            ahead = 0;
            continue;
        }
        if place(token) < prefix_at {
            ahead = tokens.len() + 1;
        }
        tokens.push((lexed.text(token), *token));
    }
    let previous = ahead.checked_sub(1).map(|at| tokens[at].0.to_ascii_uppercase());
    let named = relations(&tokens);

    let mut out: Vec<String> = Vec::new();
    let mut seen = HashSet::new();
    let mut offer = |names: &mut dyn Iterator<Item = &str>, quote: bool| {
        let mut found: Vec<&str> = names.filter(|n| n.to_lowercase().starts_with(&prefix)).collect();
        found.sort_by_key(|n| n.to_lowercase());
        for name in found {
            if seen.insert(name.to_lowercase()) {
                out.push(if quote { written(name) } else { name.to_string() });
            }
        }
    };

    if previous.as_deref() == Some(".") {
        let owner = ahead.checked_sub(2).map(|at| {
            let (text, token) = tokens[at];
            sqllex::identifier(token.token.kind, text)
        });
        let Some(owner) = owner else { return Vec::new() };
        let table = named.iter().find(|(_, alias)| *alias == owner).map_or(owner.as_str(), |(table, _)| table);
        if let Some(columns) = known.columns(table) {
            offer(&mut columns.iter().map(String::as_str), true);
        } else if owner == "public" {
            offer(&mut known.tables.iter().map(|(n, _)| n.as_str()), true);
        }
        return out;
    }

    if matches!(previous.as_deref(), Some("FROM" | "JOIN" | "UPDATE" | "INTO" | "TABLE")) {
        offer(&mut known.tables.iter().map(|(n, _)| n.as_str()), true);
        return out;
    }

    // The columns of what the statement reads, then the relations and what
    // they are called, then the language, then every other column.
    for (table, _) in &named {
        if let Some(columns) = known.columns(table) {
            offer(&mut columns.iter().map(String::as_str), true);
        }
    }
    offer(&mut named.iter().map(|(_, alias)| alias.as_str()), true);
    let lower = prefix.is_empty() || before[prefix_at..].chars().all(|c| !c.is_uppercase());
    let keywords: Vec<String> = sqllex::KEYWORDS
        .iter()
        .map(|k| if lower { k.to_lowercase() } else { k.to_string() })
        .collect();
    offer(&mut keywords.iter().map(String::as_str), false);
    offer(&mut known.tables.iter().map(|(n, _)| n.as_str()), true);
    offer(&mut FUNCTIONS.iter().copied(), false);
    if named.is_empty() {
        offer(&mut known.tables.iter().flat_map(|(_, c)| c.iter().map(String::as_str)), true);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn known() -> Known {
        let table = |name: &str, columns: &[&str]| (name.to_string(), columns.iter().map(|c| c.to_string()).collect());
        Known {
            tables: vec![
                table("orders", &["id", "status", "user_id"]),
                table("users", &["id", "name", "User Name"]),
                table("Odd Table", &["only"]),
            ],
        }
    }

    /// `|` is the cursor.
    fn at(text: &str) -> Vec<String> {
        let byte = text.find('|').expect("a cursor");
        suggest(&text.replacen('|', "", 1), byte, &known())
    }

    #[test]
    fn a_dot_offers_the_columns_of_what_is_before_it() {
        assert_eq!(at("select o.| from orders o"), ["id", "status", "user_id"]);
        assert_eq!(at("select u.na| from orders o join users as u on true"), ["name"]);
        assert_eq!(at("select orders.st| from orders"), ["status"]);
        assert_eq!(at("select u.| from orders o, users u"), ["id", "name", "\"User Name\""]);
        assert!(at("select z.| from orders o").is_empty());
    }

    #[test]
    fn after_from_only_relations() {
        assert_eq!(at("select * from o|"), ["\"Odd Table\"", "orders"]);
        assert_eq!(at("select * from orders join u|"), ["users"]);
        assert_eq!(at("update |"), ["\"Odd Table\"", "orders", "users"]);
    }

    #[test]
    fn a_statement_s_own_columns_come_first() {
        let found = at("select us| from orders");
        assert_eq!(found[0], "user_id");
        assert!(found.contains(&"users".to_string()));
        assert!(found.iter().any(|f| f == "using"), "{found:?}");
        // Only the statement the cursor is in counts.
        let found = at("select * from users; select na|");
        assert!(found.contains(&"name".to_string()), "no table yet, so any column");
        let found = at("select * from users; select na| from orders");
        assert!(!found.contains(&"name".to_string()));
    }

    #[test]
    fn a_keyword_takes_the_case_it_is_typed_in() {
        assert!(at("sel|").contains(&"select".to_string()));
        assert!(at("SEL|").contains(&"SELECT".to_string()));
    }

    #[test]
    fn nothing_inside_a_string_or_a_comment() {
        assert!(at("select 'se| x'").is_empty());
        assert!(at("select 1 -- se|").is_empty());
    }

    #[test]
    fn a_name_is_quoted_when_it_has_to_be() {
        assert_eq!(written("orders"), "orders");
        assert_eq!(written("Orders"), "\"Orders\"");
        assert_eq!(written("select"), "\"select\"");
        assert_eq!(written("2fa"), "\"2fa\"");
        assert_eq!(written("user"), "\"user\"");
        assert_eq!(written("status"), "status");
        assert!(RESERVED.is_sorted());
    }
}
